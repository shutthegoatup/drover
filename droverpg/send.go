package droverpg

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/pgdb"
	"github.com/shutthegoatup/drover/internal/sendspec"
)

// Send sends a job to the queue. Data is encoded as JSON, unless it is a json.RawMessage.
func (c *Client) Send(ctx context.Context, queue string, data any, opts ...drover.SendOption) (drover.Sent, error) {
	m, err := sendspec.Resolve(drover.Message{Queue: queue, Data: data, Options: opts})
	if err != nil {
		return drover.Sent{}, err
	}
	trace := c.traceOf(ctx)
	if m.Debounce {
		sent, err := c.debounce(ctx, m, trace)
		return sent, refused(err)
	}
	sent, err := c.insert(ctx, []sendspec.Message{m}, trace)
	if err != nil {
		return drover.Sent{}, refused(err)
	}
	return sent[0], nil
}

// SendMany sends the jobs in one statement: all of them, or none if a queue or a job
// depended on is missing. A job may depend on another in the batch, given its ID. Debounce
// is not supported here; use Send.
func (c *Client) SendMany(ctx context.Context, msgs ...drover.Message) ([]drover.Sent, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	batch, err := sendspec.ResolveMany(msgs)
	if err != nil {
		return nil, err
	}
	sent, err := c.insert(ctx, batch, c.traceOf(ctx))
	return sent, refused(err)
}

func (c *Client) traceOf(ctx context.Context) []byte {
	if c.trace == nil {
		return nil
	}
	return c.trace(ctx)
}

func (c *Client) insert(ctx context.Context, batch []sendspec.Message, trace []byte) ([]drover.Sent, error) {
	arg := dbsqlc.InsertDependentJobsParams{Now: c.clock()}
	for _, m := range batch {
		arg.ID = append(arg.ID, m.ID)
		arg.Queue = append(arg.Queue, m.Queue)
		arg.Priority = append(arg.Priority, int32(m.Priority))
		arg.Data = append(arg.Data, m.Data)
		arg.RunAt = append(arg.RunAt, m.RunAt)
		arg.Absolute = append(arg.Absolute, m.Absolute)
		arg.Delay = append(arg.Delay, m.Delay)
		arg.MaxAttempts = append(arg.MaxAttempts, int32(m.MaxAttempts))
		arg.Key = append(arg.Key, m.Key)
		arg.UniqueScope = append(arg.UniqueScope, string(m.Scope))
		arg.UniquePeriod = append(arg.UniquePeriod, m.Period)
		arg.Trace = append(arg.Trace, trace)
		arg.GroupKey = append(arg.GroupKey, m.Group)
		for _, d := range m.Deps {
			arg.DepOrd = append(arg.DepOrd, int32(len(arg.DepOrd)))
			arg.DepJob = append(arg.DepJob, m.ID)
			arg.DepOn = append(arg.DepOn, d.ID)
			arg.DepRequired = append(arg.DepRequired, d.Required)
		}
	}
	var rows []dbsqlc.InsertDependentJobsRow
	err := c.retryRaces(ctx, func() (err error) {
		if !dependsWithin(batch) {
			rows, err = c.insertRows(ctx, c.conn(), arg)
			return err
		}
		// A job the batch inserts cancelled, because a job it needs already failed, leaves
		// those of the batch waiting for it to be released by a later statement.
		return c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			var err error
			if rows, err = c.insertRows(ctx, tx, arg); err != nil {
				return err
			}
			var cancelled []uuid.UUID
			for _, r := range rows {
				if r.Cancelled {
					cancelled = append(cancelled, r.ID)
				}
			}
			return c.releaseDependents(ctx, tx, cancelled)
		})
	})
	if err != nil {
		return nil, err
	}
	byID := make(map[uuid.UUID]dbsqlc.InsertDependentJobsRow, len(rows))
	for _, r := range rows {
		if !r.QueueExists {
			return nil, fmt.Errorf("%w: %q", drover.ErrQueueNotFound, queueOf(batch, r.ID))
		}
		byID[r.ID] = r
	}
	for _, r := range rows {
		if r.MissingDependency != (uuid.UUID{}) {
			return nil, fmt.Errorf("%w: job %s depends on %s", drover.ErrJobNotFound, r.ID, r.MissingDependency)
		}
	}
	sent := make([]drover.Sent, len(batch))
	var dups []duplicate
	for i, m := range batch {
		if r := byID[m.ID]; r.Inserted {
			sent[i] = drover.Sent{ID: m.ID}
		} else {
			sent[i] = drover.Sent{Duplicate: true}
			dups = append(dups, duplicate{index: i, msg: m, slot: r.UniqueSlot})
		}
	}
	if err := c.findDuplicates(ctx, dups, sent); err != nil {
		return nil, err
	}
	return sent, nil
}

type duplicate struct {
	index int
	msg   sendspec.Message
	slot  time.Time
}

// findDuplicates sets the ID of each duplicate to that of the job that took its place, in a
// statement of its own: the insert's snapshot cannot see a job committed while it ran.
// Outside the caller's transaction the insert has committed by then, so a failed lookup
// leaves the IDs zero rather than report a send that took effect as failed.
func (c *Client) findDuplicates(ctx context.Context, dups []duplicate, sent []drover.Sent) error {
	if len(dups) == 0 {
		return nil
	}
	var arg dbsqlc.FindDuplicatesParams
	for _, d := range dups {
		arg.ID = append(arg.ID, d.msg.ID)
		arg.Queue = append(arg.Queue, d.msg.Queue)
		arg.Key = append(arg.Key, d.msg.Key)
		arg.HasSlot = append(arg.HasSlot, d.msg.Scope == drover.UniquePeriod)
		arg.UniqueSlot = append(arg.UniqueSlot, d.slot)
	}
	rows, err := c.queries.FindDuplicates(ctx, c.conn(), arg)
	if err != nil {
		if _, inTx := c.db.(pgx.Tx); inTx {
			return err
		}
		c.logger.WarnContext(ctx, "drover: finding the jobs duplicates were sent as", "err", err)
		return nil
	}
	for _, r := range rows {
		sent[dups[r.Ord-1].index].ID = r.Holder
	}
	return nil
}

// insertRows inserts the batch with InsertJobs, unless a job in it depends on others.
func (c *Client) insertRows(ctx context.Context, db pgdb.Conn, arg dbsqlc.InsertDependentJobsParams) ([]dbsqlc.InsertDependentJobsRow, error) {
	if len(arg.DepJob) > 0 {
		return c.queries.InsertDependentJobs(ctx, db, arg)
	}
	rows, err := c.queries.InsertJobs(ctx, db, dbsqlc.InsertJobsParams{
		Now: arg.Now, ID: arg.ID, Queue: arg.Queue, Priority: arg.Priority, Data: arg.Data,
		RunAt: arg.RunAt, Absolute: arg.Absolute, Delay: arg.Delay, MaxAttempts: arg.MaxAttempts,
		Key: arg.Key, UniqueScope: arg.UniqueScope, UniquePeriod: arg.UniquePeriod, Trace: arg.Trace,
		GroupKey: arg.GroupKey,
	})
	out := make([]dbsqlc.InsertDependentJobsRow, len(rows))
	for i, r := range rows {
		out[i] = dbsqlc.InsertDependentJobsRow{ID: r.ID, QueueExists: r.QueueExists, Inserted: r.Inserted, UniqueSlot: r.UniqueSlot}
	}
	return out, err
}

// dependsWithin reports whether a job of the batch depends on another of it.
func dependsWithin(batch []sendspec.Message) bool {
	if len(batch) < 2 {
		return false
	}
	ids := make(map[uuid.UUID]bool, len(batch))
	for _, m := range batch {
		ids[m.ID] = true
	}
	for _, m := range batch {
		for _, d := range m.Deps {
			if ids[d.ID] {
				return true
			}
		}
	}
	return false
}

func queueOf(batch []sendspec.Message, id uuid.UUID) string {
	for _, m := range batch {
		if m.ID == id {
			return m.Queue
		}
	}
	return ""
}

func (c *Client) debounce(ctx context.Context, m sendspec.Message, trace []byte) (drover.Sent, error) {
	var maxAttempts *int32
	if m.MaxAttempts > 0 {
		n := int32(m.MaxAttempts)
		maxAttempts = &n
	}
	arg := dbsqlc.DebounceJobParams{
		Queue:       m.Queue,
		Now:         c.clock(),
		ID:          m.ID,
		Priority:    int32(m.Priority),
		Data:        m.Data,
		MaxAttempts: maxAttempts,
		Key:         m.Key,
		Trace:       trace,
		GroupKey:    m.Group,
		Absolute:    m.Absolute,
		RunAt:       m.RunAt,
		Delay:       m.Delay,
	}
	var (
		r   dbsqlc.DebounceJobRow
		err error
	)
	if c.conn().InCallersTx() {
		// A taken id fails the insert, which would abort the caller's transaction.
		err = c.conn().InTx(ctx, func(tx pgdb.Conn) (err error) {
			r, err = c.queries.DebounceJob(ctx, tx, arg)
			return err
		})
	} else {
		r, err = c.queries.DebounceJob(ctx, c.conn(), arg)
	}
	switch {
	case pgCode(err) == uniqueViolation:
		// The key's conflict is handled in SQL; this is a job with the same id.
	case err != nil:
		return drover.Sent{}, err
	case !r.QueueExists:
		return drover.Sent{}, fmt.Errorf("%w: %q", drover.ErrQueueNotFound, m.Queue)
	case r.ID == m.ID:
		return drover.Sent{ID: m.ID}, nil
	case r.ID != uuid.UUID{}:
		return drover.Sent{ID: r.ID, Duplicate: true}, nil
	}
	sent := []drover.Sent{{Duplicate: true}}
	err = c.findDuplicates(ctx, []duplicate{{msg: m}}, sent)
	return sent[0], err
}
