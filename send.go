package drover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

// A SendOption sets how a job is sent.
type SendOption func(*sendOptions)

type sendOptions struct {
	id          uuid.UUID
	runAt       time.Time
	absolute    bool
	delay       time.Duration
	priority    int
	maxAttempts int
	key         string
	scope       dbsqlc.UniqueScope
	period      time.Duration
	debounce    bool
	deps        []dependency
	tags        []string
	group       string
	grouped     bool
}

type dependency struct {
	id       uuid.UUID
	required bool
}

// DependsOn makes the job wait, in StatePending, until each of the jobs with the ids has
// completed. Its run time still counts from the send: a job sent with After(time.Hour) runs
// an hour after it was sent or once released, whichever is later. If one of them fails for
// good or is cancelled instead, the job is cancelled, and so are the jobs that depend on it.
// Retrying a failed job does not bring back the jobs it cancelled.
//
// Each id must be of a job that exists, or of one sent earlier or later in the same
// SendMany; a job deleted by its queue's Retention no longer exists. Sending fails with
// ErrJobNotFound otherwise. A job that depends on others cannot hold a dedupe key.
//
// Sending locks the jobs depended on against settling until the send commits, so in a
// transaction of your own (Client.With) commit soon after: a worker settling one of them,
// or extending its lease, waits for you.
//
// Depending on many jobs gives fan-in: send the parts, then a job that depends on them all.
func DependsOn(ids ...uuid.UUID) SendOption {
	return depend(ids, true)
}

// AfterFinished makes the job wait, in StatePending, until each of the jobs with the ids
// has finished, however it ended: the job to send when a batch is done, whether or not all
// of it succeeded. Otherwise it is like DependsOn.
func AfterFinished(ids ...uuid.UUID) SendOption {
	return depend(ids, false)
}

func depend(ids []uuid.UUID, required bool) SendOption {
	return func(o *sendOptions) {
		for _, id := range ids {
			o.deps = append(o.deps, dependency{id, required})
		}
	}
}

// Tags labels the job with the tags, in the order given, for JobFilter to select it by. They
// are kept through its retries and on its copy in a dead-letter queue, and a Debounce
// replaces them with its own. Tags given in several options add up: a job may have up to 32,
// each distinct and of 1 to 128 bytes of UTF-8 text.
func Tags(tags ...string) SendOption {
	return func(o *sendOptions) { o.tags = append(o.tags, tags...) }
}

const (
	maxTags   = 32
	maxTagLen = 128
)

// checkTags returns an error saying what is wrong with the tags, or nil.
func checkTags(tags []string) error {
	if len(tags) > maxTags {
		return fmt.Errorf("%d tags, more than %d", len(tags), maxTags)
	}
	for i, t := range tags {
		switch {
		case t == "":
			return errors.New("an empty tag")
		case len(t) > maxTagLen:
			return fmt.Errorf("tag %.20q... is longer than %d bytes", t, maxTagLen)
		case !utf8.ValidString(t) || strings.ContainsRune(t, 0):
			return fmt.Errorf("tag %q is not text Postgres can store", t)
		case slices.Contains(tags[:i], t):
			return fmt.Errorf("tag %q given twice", t)
		}
	}
	return nil
}

// tagsJSON encodes tags as the JSON array InsertJobs takes, or nil for none.
func tagsJSON(tags []string) []byte {
	if len(tags) == 0 {
		return nil
	}
	raw, _ := json.Marshal(tags)
	return raw
}

// Group puts the job in a group, such as the tenant or account it works for, so that the
// queue's QueueConfig.MaxRunningPerGroup bounds how many of the group's jobs run at once
// across every worker. With a limit of 1 the group's jobs run one at a time, starting in
// the order the queue serves them. A group is not a dedupe key, and the two can be given
// together. It is kept through the job's retries and on its copy in a dead-letter queue, a
// Debounce replaces it with its own, and it means nothing in a queue without the limit. A
// group is 1 to 128 bytes of UTF-8 text; the last Group given wins.
func Group(name string) SendOption {
	return func(o *sendOptions) { o.group, o.grouped = name, true }
}

const maxGroupLen = 128

// checkGroup returns an error saying what is wrong with a group set by Group, or nil.
func checkGroup(g string) error {
	switch {
	case g == "":
		return errors.New("an empty group")
	case len(g) > maxGroupLen:
		return fmt.Errorf("group %.20q... is longer than %d bytes", g, maxGroupLen)
	case !utf8.ValidString(g) || strings.ContainsRune(g, 0):
		return fmt.Errorf("group %q is not text Postgres can store", g)
	}
	return nil
}

// ID gives the job an id chosen up front, so the sender can record it first. Sending a job
// whose id exists already is a duplicate. By default each job gets a new UUIDv7.
func ID(id uuid.UUID) SendOption { return func(o *sendOptions) { o.id = id } }

// At makes the job ready at t.
func At(t time.Time) SendOption {
	return func(o *sendOptions) { o.runAt, o.absolute = t, true }
}

// After makes the job ready d from now, by the database's clock.
func After(d time.Duration) SendOption {
	return func(o *sendOptions) { o.delay, o.absolute = d, false }
}

// Priority orders ready jobs: higher runs first. Default 0.
func Priority(p int) SendOption { return func(o *sendOptions) { o.priority = p } }

// MaxAttempts overrides the queue's MaxAttempts for this job.
func MaxAttempts(n int) SendOption { return func(o *sendOptions) { o.maxAttempts = n } }

// UniqueFor makes the job a duplicate of any job sent with the key in the same period,
// counted in fixed slots from the Unix epoch, unless that job was cancelled. The key holds
// while that job is kept, so the queue's Retention should be longer than period.
func UniqueFor(key string, period time.Duration) SendOption {
	return unique(key, dbsqlc.UniqueScopePeriod, period, false)
}

// UniqueWhileQueued makes the job a duplicate of a job with the key that no worker has
// claimed yet.
func UniqueWhileQueued(key string) SendOption {
	return unique(key, dbsqlc.UniqueScopeQueued, 0, false)
}

// UniqueWhileUnfinished makes the job a duplicate of a job with the key that has not
// finished.
func UniqueWhileUnfinished(key string) SendOption {
	return unique(key, dbsqlc.UniqueScopeUnfinished, 0, false)
}

// Debounce replaces the payload, priority, run time, tags and group of the job with the key that no
// worker has claimed yet, or sends a new one. Combined with After, the newest payload runs
// once the sends stop for that long.
func Debounce(key string) SendOption {
	return unique(key, dbsqlc.UniqueScopeQueued, 0, true)
}

func unique(key string, scope dbsqlc.UniqueScope, period time.Duration, debounce bool) SendOption {
	return func(o *sendOptions) {
		o.key, o.scope, o.period, o.debounce = key, scope, period, debounce
	}
}

// Sent is the outcome of sending one job.
type Sent struct {
	// ID is the job's id. For a duplicate it is the id of the job in the same queue that
	// took its place: the one with the id sent, the one holding its key, or the waiting job
	// a debounce replaced. It is the zero UUID if that job is gone, or finished and no longer
	// holds the key, by the time drover looks, or if the lookup failed after the send
	// committed.
	ID uuid.UUID
	// Duplicate reports that no new job was created.
	Duplicate bool
}

// Message is one job for SendMany.
type Message struct {
	Queue   string
	Data    any
	Options []SendOption
}

// Send sends a job to the queue. Data is encoded as JSON, unless it is a json.RawMessage.
func (c *Client) Send(ctx context.Context, queue string, data any, opts ...SendOption) (Sent, error) {
	m, err := message(Message{Queue: queue, Data: data, Options: opts})
	if err != nil {
		return Sent{}, err
	}
	trace := c.traceOf(ctx)
	if m.opts.debounce {
		sent, err := c.debounce(ctx, m, trace)
		return sent, refused(err)
	}
	sent, err := c.insert(ctx, []prepared{m}, trace)
	if err != nil {
		return Sent{}, refused(err)
	}
	return sent[0], nil
}

// SendMany sends the jobs in one statement: all of them, or none if a queue or a job
// depended on is missing. A job may depend on another in the batch, given its ID. Debounce
// is not supported here; use Send.
func (c *Client) SendMany(ctx context.Context, msgs ...Message) ([]Sent, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	batch, err := prepareMany(msgs)
	if err != nil {
		return nil, err
	}
	sent, err := c.insert(ctx, batch, c.traceOf(ctx))
	return sent, refused(err)
}

func prepareMany(msgs []Message) ([]prepared, error) {
	batch := make([]prepared, len(msgs))
	byID := make(map[uuid.UUID]*prepared, len(msgs))
	for i, msg := range msgs {
		m, err := message(msg)
		if err != nil {
			return nil, err
		}
		if m.opts.debounce {
			return nil, invalidf("drover: SendMany cannot debounce; use Send")
		}
		if byID[m.opts.id] != nil {
			return nil, invalidf("drover: id %s is sent twice", m.opts.id)
		}
		batch[i] = m
		byID[m.opts.id] = &batch[i]
	}
	if err := checkBatchDeps(batch, byID); err != nil {
		return nil, err
	}
	return batch, nil
}

// checkBatchDeps refuses dependencies within a batch that could never be met: on a job
// that may turn out to be a duplicate, or in a cycle.
func checkBatchDeps(batch []prepared, byID map[uuid.UUID]*prepared) error {
	for _, m := range batch {
		for _, d := range m.opts.deps {
			if p := byID[d.id]; p != nil && p.opts.key != "" {
				return invalidf("drover: job %s depends on job %s in the same batch, which holds a dedupe key", m.opts.id, d.id)
			}
		}
	}
	const (
		unvisited = iota
		visiting
		done
	)
	mark := make(map[uuid.UUID]int, len(batch))
	var visit func(id uuid.UUID) error
	visit = func(id uuid.UUID) error {
		switch mark[id] {
		case visiting:
			return invalidf("drover: job %s depends on itself through jobs in the same batch", id)
		case done:
			return nil
		}
		mark[id] = visiting
		for _, d := range byID[id].opts.deps {
			if byID[d.id] != nil {
				if err := visit(d.id); err != nil {
					return err
				}
			}
		}
		mark[id] = done
		return nil
	}
	for _, m := range batch {
		if err := visit(m.opts.id); err != nil {
			return err
		}
	}
	return nil
}

type prepared struct {
	queue string
	data  []byte
	opts  sendOptions
}

func message(msg Message) (prepared, error) {
	if msg.Queue == "" {
		return prepared{}, invalidf("drover: empty queue name")
	}
	var o sendOptions
	for _, opt := range msg.Options {
		opt(&o)
	}
	switch {
	case o.priority < math.MinInt32 || o.priority > math.MaxInt32:
		return prepared{}, invalidf("drover: priority %d out of range", o.priority)
	case o.maxAttempts < 0 || o.maxAttempts > math.MaxInt32:
		return prepared{}, invalidf("drover: MaxAttempts %d out of range", o.maxAttempts)
	case o.scope != "" && o.key == "":
		return prepared{}, invalidf("drover: empty dedupe key")
	case o.scope == dbsqlc.UniqueScopePeriod && o.period <= 0:
		return prepared{}, invalidf("drover: UniqueFor needs a positive period")
	case len(o.deps) > 0 && o.key != "":
		return prepared{}, invalidf("drover: a job that depends on others cannot hold a dedupe key")
	}
	if err := checkTags(o.tags); err != nil {
		return prepared{}, invalidf("drover: %w", err)
	}
	if o.grouped {
		if err := checkGroup(o.group); err != nil {
			return prepared{}, invalidf("drover: %w", err)
		}
	}
	if o.id == (uuid.UUID{}) {
		o.id = uuid.NewV7()
	}
	deps, err := mergeDeps(o.id, o.deps)
	if err != nil {
		return prepared{}, err
	}
	o.deps = deps
	data, err := encode(msg.Data)
	if err != nil {
		return prepared{}, invalidf("drover: encoding data for %q: %w", msg.Queue, err)
	}
	return prepared{queue: msg.Queue, data: data, opts: o}, nil
}

// mergeDeps folds repeated ids into one dependency, required if any of them was.
func mergeDeps(self uuid.UUID, deps []dependency) ([]dependency, error) {
	var out []dependency
	at := make(map[uuid.UUID]int, len(deps))
	for _, d := range deps {
		switch i, seen := at[d.id]; {
		case d.id == self:
			return nil, invalidf("drover: job %s depends on itself", self)
		case d.id == (uuid.UUID{}):
			return nil, invalidf("drover: depends on the zero id")
		case seen:
			out[i].required = out[i].required || d.required
		default:
			at[d.id] = len(out)
			out = append(out, d)
		}
	}
	return out, nil
}

func encode(v any) ([]byte, error) {
	if raw, ok := v.(json.RawMessage); ok {
		if raw == nil {
			return []byte("null"), nil
		}
		if !json.Valid(raw) {
			return nil, errors.New("invalid JSON")
		}
		return raw, nil
	}
	return json.Marshal(v)
}

func (c *Client) traceOf(ctx context.Context) []byte {
	if c.trace == nil {
		return nil
	}
	return c.trace(ctx)
}

func (c *Client) insert(ctx context.Context, batch []prepared, trace []byte) ([]Sent, error) {
	arg := dbsqlc.InsertDependentJobsParams{Now: c.clock()}
	for _, m := range batch {
		o := m.opts
		arg.ID = append(arg.ID, o.id)
		arg.Queue = append(arg.Queue, m.queue)
		arg.Priority = append(arg.Priority, int32(o.priority))
		arg.Data = append(arg.Data, m.data)
		arg.RunAt = append(arg.RunAt, o.runAt)
		arg.Absolute = append(arg.Absolute, o.absolute)
		arg.Delay = append(arg.Delay, o.delay)
		arg.MaxAttempts = append(arg.MaxAttempts, int32(o.maxAttempts))
		arg.Key = append(arg.Key, o.key)
		arg.UniqueScope = append(arg.UniqueScope, string(o.scope))
		arg.UniquePeriod = append(arg.UniquePeriod, o.period)
		arg.Trace = append(arg.Trace, trace)
		arg.Tags = append(arg.Tags, tagsJSON(o.tags))
		arg.GroupKey = append(arg.GroupKey, o.group)
		for _, d := range o.deps {
			arg.DepOrd = append(arg.DepOrd, int32(len(arg.DepOrd)))
			arg.DepJob = append(arg.DepJob, o.id)
			arg.DepOn = append(arg.DepOn, d.id)
			arg.DepRequired = append(arg.DepRequired, d.required)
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
		return c.inTx(ctx, func(tx templated) error {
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
			return nil, fmt.Errorf("%w: %q", ErrQueueNotFound, queueOf(batch, r.ID))
		}
		byID[r.ID] = r
	}
	for _, r := range rows {
		if r.MissingDependency != (uuid.UUID{}) {
			return nil, fmt.Errorf("%w: job %s depends on %s", ErrJobNotFound, r.ID, r.MissingDependency)
		}
	}
	sent := make([]Sent, len(batch))
	var dups []duplicate
	for i, m := range batch {
		if r := byID[m.opts.id]; r.Inserted {
			sent[i] = Sent{ID: m.opts.id}
		} else {
			sent[i] = Sent{Duplicate: true}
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
	msg   prepared
	slot  time.Time
}

// findDuplicates sets the ID of each duplicate to that of the job that took its place, in a
// statement of its own: the insert's snapshot cannot see a job committed while it ran.
// Outside the caller's transaction the insert has committed by then, so a failed lookup
// leaves the IDs zero rather than report a send that took effect as failed.
func (c *Client) findDuplicates(ctx context.Context, dups []duplicate, sent []Sent) error {
	if len(dups) == 0 {
		return nil
	}
	var arg dbsqlc.FindDuplicatesParams
	for _, d := range dups {
		arg.ID = append(arg.ID, d.msg.opts.id)
		arg.Queue = append(arg.Queue, d.msg.queue)
		arg.Key = append(arg.Key, d.msg.opts.key)
		arg.HasSlot = append(arg.HasSlot, d.msg.opts.scope == dbsqlc.UniqueScopePeriod)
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
func (c *Client) insertRows(ctx context.Context, db templated, arg dbsqlc.InsertDependentJobsParams) ([]dbsqlc.InsertDependentJobsRow, error) {
	if len(arg.DepJob) > 0 {
		return c.queries.InsertDependentJobs(ctx, db, arg)
	}
	rows, err := c.queries.InsertJobs(ctx, db, dbsqlc.InsertJobsParams{
		Now: arg.Now, ID: arg.ID, Queue: arg.Queue, Priority: arg.Priority, Data: arg.Data,
		RunAt: arg.RunAt, Absolute: arg.Absolute, Delay: arg.Delay, MaxAttempts: arg.MaxAttempts,
		Key: arg.Key, UniqueScope: arg.UniqueScope, UniquePeriod: arg.UniquePeriod, Trace: arg.Trace,
		Tags: arg.Tags, GroupKey: arg.GroupKey,
	})
	out := make([]dbsqlc.InsertDependentJobsRow, len(rows))
	for i, r := range rows {
		out[i] = dbsqlc.InsertDependentJobsRow{ID: r.ID, QueueExists: r.QueueExists, Inserted: r.Inserted, UniqueSlot: r.UniqueSlot}
	}
	return out, err
}

// dependsWithin reports whether a job of the batch depends on another of it.
func dependsWithin(batch []prepared) bool {
	if len(batch) < 2 {
		return false
	}
	ids := make(map[uuid.UUID]bool, len(batch))
	for _, m := range batch {
		ids[m.opts.id] = true
	}
	for _, m := range batch {
		for _, d := range m.opts.deps {
			if ids[d.id] {
				return true
			}
		}
	}
	return false
}

func queueOf(batch []prepared, id uuid.UUID) string {
	for _, m := range batch {
		if m.opts.id == id {
			return m.queue
		}
	}
	return ""
}

func (c *Client) debounce(ctx context.Context, m prepared, trace []byte) (Sent, error) {
	o := m.opts
	var maxAttempts *int32
	if o.maxAttempts > 0 {
		n := int32(o.maxAttempts)
		maxAttempts = &n
	}
	arg := dbsqlc.DebounceJobParams{
		Queue:       m.queue,
		Now:         c.clock(),
		ID:          o.id,
		Priority:    int32(o.priority),
		Data:        m.data,
		MaxAttempts: maxAttempts,
		Key:         o.key,
		Trace:       trace,
		Tags:        o.tags,
		GroupKey:    o.group,
		Absolute:    o.absolute,
		RunAt:       o.runAt,
		Delay:       o.delay,
	}
	var (
		r   dbsqlc.DebounceJobRow
		err error
	)
	if c.inCallersTx() {
		// A taken id fails the insert, which would abort the caller's transaction.
		err = c.inTx(ctx, func(tx templated) (err error) {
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
		return Sent{}, err
	case !r.QueueExists:
		return Sent{}, fmt.Errorf("%w: %q", ErrQueueNotFound, m.queue)
	case r.ID == o.id:
		return Sent{ID: o.id}, nil
	case r.ID != uuid.UUID{}:
		return Sent{ID: r.ID, Duplicate: true}, nil
	}
	sent := []Sent{{Duplicate: true}}
	err = c.findDuplicates(ctx, []duplicate{{msg: m}}, sent)
	return sent[0], err
}
