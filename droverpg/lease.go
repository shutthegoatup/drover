package droverpg

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/groupturn"
	"github.com/shutthegoatup/drover/internal/invalid"
	"github.com/shutthegoatup/drover/internal/pgdb"
	"github.com/shutthegoatup/drover/internal/pgtext"
)

// Fetch leases up to limit of the queue's ready jobs, highest priority first and then in
// the order they became ready. Each job carries its lease, which its settle must name. In
// a queue with MaxRunningPerGroup, it takes the groups in turn instead; see there.
//
// Within a REPEATABLE READ or SERIALIZABLE transaction, a fetch from a queue with
// MaxRunning or MaxRunningPerGroup counts running jobs from the transaction's snapshot and
// can exceed the limit; fetch from such queues outside a transaction or in a READ
// COMMITTED one. One from a queue with RateLimit fails with a serialization error instead
// if another fetch took jobs from the queue since the transaction's snapshot.
//
// A fetch that races another transaction and fails, as it can on YugabyteDB, is sent again
// up to Config.FetchRetries times, unless it runs in the caller's transaction. So is a
// settle: Complete, Fail, Release or Cancel.
func (c *Client) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	if limit <= 0 || limit > math.MaxInt32 {
		return nil, invalid.Errorf("drover: fetch limit %d out of range", limit)
	}
	arg := dbsqlc.ClaimJobsParams{Now: c.clock(), Queue: queue, Max: int32(limit)}
	if id := drover.WorkerID(ctx); id != "" {
		arg.Worker = &id
	}
	if turn, ok := c.groupTurns.Load(queue); ok {
		arg.AfterGroup = turn.(string)
	}
	var (
		gate dbsqlc.GateQueueRow
		rows []dbsqlc.Job
	)
	err := c.retryRaces(ctx, func() (err error) {
		gate, rows, err = c.claim(ctx, arg)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !gate.QueueExists {
		return nil, fmt.Errorf("%w: %q", drover.ErrQueueNotFound, queue)
	}
	jobs := rawJobs(rows)
	for _, j := range jobs {
		j.History = gate.History
	}
	if gate.Grouped && len(jobs) > 0 {
		groups := make([]string, len(jobs))
		for i, j := range jobs {
			groups[i] = j.Group
		}
		c.groupTurns.Store(queue, groupturn.Last(arg.AfterGroup, groups))
	}
	slices.SortFunc(jobs, fetchOrder)
	return jobs, nil
}

// retryRaces runs op, and again up to Config.FetchRetries times while it fails for racing
// another transaction. Outside the caller's transaction a failed op changed nothing and can
// run again. Inside it, the failure aborted the caller's, so it is not retried. A DB that
// does not say whether it is in a transaction is retried, and if the caller had begun one
// the rerun answers 25P02, leaving the race as the error to report.
func (c *Client) retryRaces(ctx context.Context, op func() error) error {
	inTx := c.conn().InCallersTx()
	err := op()
	if inTx {
		return err
	}
	for retry := range c.fetchRetries {
		if !raced(err) || !sleep(ctx, c.retryWait(retry)) {
			break
		}
		again := op()
		if pgCode(again) == inFailedTransaction {
			break
		}
		err = again
	}
	return err
}

const (
	raceRetryBase = 2 * time.Millisecond
	raceRetryCap  = 100 * time.Millisecond
)

// raceRetryWait is how long to wait before the retry'th retry of a race: exponential
// backoff with full jitter, so statements that raced one another do not race again in
// lockstep.
func raceRetryWait(retry int) time.Duration {
	limit := raceRetryCap
	if retry < 16 {
		limit = min(raceRetryBase<<retry, raceRetryCap)
	}
	return rand.N(limit + 1)
}

// sleep waits d, and reports false if ctx was done first.
func sleep(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// claim sends the claim as one batch. A pgx.Batch keeps state from being sent, so each
// attempt needs a new one.
func (c *Client) claim(ctx context.Context, arg dbsqlc.ClaimJobsParams) (dbsqlc.GateQueueRow, []dbsqlc.Job, error) {
	var b pgx.Batch
	dbsqlc.QueueClaim(&b, c.sql.Rewrite, arg)
	br := c.db.SendBatch(ctx, &b)
	gate, rows, err := dbsqlc.ReadClaim(br)
	if closeErr := br.Close(); err == nil {
		err = closeErr
	}
	return gate, rows, err
}

func fetchOrder(a, b *drover.RawJob) int {
	return cmp.Or(
		cmp.Compare(b.Priority, a.Priority),
		a.RunAt.Compare(b.RunAt),
		a.ID.Compare(b.ID),
	)
}

// checkJSON reports whether raw, unless empty, is valid JSON.
func checkJSON(what string, raw json.RawMessage) error {
	if len(raw) > 0 && !json.Valid(raw) {
		return invalid.Errorf("drover: %s is not valid JSON", what)
	}
	return nil
}

// cleanLog makes s storable as Postgres text, which refuses NUL and invalid UTF-8, and
// cuts it at MaxLogChunk.
func cleanLog(s string) string {
	return pgtext.Cut(pgtext.Storable(s), drover.MaxLogChunk)
}

// Extend renews leases, all in one statement, and reports for each whether its attempt
// still holds the job. A lease that has run out is renewed too, if no one has reclaimed it.
func (c *Client) Extend(ctx context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	if len(beats) == 0 {
		return nil, nil
	}
	arg := dbsqlc.ExtendLeasesParams{Now: c.clock()}
	for _, hb := range beats {
		if err := checkJSON("progress", hb.Progress); err != nil {
			return nil, err
		}
		arg.ID = append(arg.ID, hb.Lease.ID)
		arg.Queue = append(arg.Queue, hb.Lease.Queue)
		arg.Attempt = append(arg.Attempt, int32(hb.Lease.Attempt))
		arg.Progress = append(arg.Progress, []byte(hb.Progress))
		arg.Log = append(arg.Log, cleanLog(hb.Log))
		arg.LogSeq = append(arg.LogSeq, int32(hb.LogSeq))
	}
	rows, err := c.queries.ExtendLeases(ctx, c.conn(), arg)
	if err != nil {
		return nil, err
	}
	type attempt struct {
		id uuid.UUID
		n  int
	}
	held := make(map[attempt]dbsqlc.ExtendLeasesRow, len(rows))
	for _, r := range rows {
		held[attempt{r.ID, int(r.Attempt)}] = r
	}
	out := make([]drover.Extension, len(beats))
	for i, hb := range beats {
		out[i].Lease = hb.Lease
		// A lease capped by a passed deadline is renewed to nothing: the attempt is over.
		if r, ok := held[attempt{hb.Lease.ID, hb.Lease.Attempt}]; ok && r.LeaseLeft > 0 {
			out[i].Held = true
			out[i].LeaseLeft = r.LeaseLeft
			if r.HasDeadline {
				out[i].DeadlineLeft = r.DeadlineLeft
			}
		}
	}
	return out, nil
}

// Complete ends the attempt's job successfully, recording output, which may be nil, and
// releases the jobs that waited only for it.
//
// In a REPEATABLE READ or SERIALIZABLE transaction, a settle cannot see a dependent sent
// after the transaction's snapshot; the supervisor's release pass releases it instead.
func (c *Client) Complete(ctx context.Context, lease drover.Lease, output json.RawMessage) error {
	if err := checkJSON("output", output); err != nil {
		return err
	}
	var n int64
	err := c.retryRaces(ctx, func() (err error) {
		var b pgx.Batch
		dbsqlc.QueueComplete(&b, c.sql.Rewrite, dbsqlc.CompleteJobParams{
			Output: output, ID: lease.ID, Queue: lease.Queue, Attempt: int32(lease.Attempt), Now: c.clock(),
		})
		br := c.db.SendBatch(ctx, &b)
		n, err = dbsqlc.ReadComplete(br)
		if closeErr := br.Close(); err == nil {
			err = closeErr
		}
		return err
	})
	return c.settled(ctx, lease, n, err, dbsqlc.AttemptOutcomeCompleted)
}

// releaseDependents releases the dependents of jobs that an earlier statement in tx
// finished or deleted, then those of the dependents it cancelled, one generation per
// statement: each must see the edges sent while the one before waited for locks.
func (c *Client) releaseDependents(ctx context.Context, tx pgdb.Conn, ids []uuid.UUID) error {
	_, err := c.releaseCounting(ctx, tx, ids)
	return err
}

// releaseCounting is releaseDependents, reporting how many jobs it changed.
func (c *Client) releaseCounting(ctx context.Context, tx pgdb.Conn, ids []uuid.UUID) (int, error) {
	changed := 0
	for len(ids) > 0 {
		rows, err := c.queries.ReleaseDependents(ctx, tx, dbsqlc.ReleaseDependentsParams{ID: ids, Now: c.clock()})
		if err != nil {
			return changed, err
		}
		changed += len(rows)
		ids = ids[:0:0]
		for _, r := range rows {
			if r.State == dbsqlc.JobStateCancelled {
				ids = append(ids, r.ID)
			}
		}
	}
	return changed, nil
}

// Fail records a failed attempt. The job runs again after the retry delay or, with its
// attempts spent, fails for good, sending a copy to the queue's dead-letter queue and
// releasing the jobs that waited for it.
func (c *Client) Fail(ctx context.Context, lease drover.Lease, f drover.Failure) error {
	if err := checkJSON("error", f.Error); err != nil {
		return err
	}
	var n int64
	err := c.retryRaces(ctx, func() error {
		return c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			rows, err := c.queries.FailJobs(ctx, tx, dbsqlc.FailJobsParams{
				Now:           c.clock(),
				ID:            []uuid.UUID{lease.ID},
				Queue:         []string{lease.Queue},
				Attempt:       []int32{int32(lease.Attempt)},
				Error:         [][]byte{f.Error},
				RetryAfter:    []time.Duration{max(f.RetryAfter, 0)},
				HasRetryAfter: []bool{f.RetryAfter > 0},
				DeadLetterID:  []uuid.UUID{uuid.NewV7()},
			})
			n = int64(len(rows))
			if err != nil || n == 0 || rows[0].State != dbsqlc.JobStateFailed {
				return err
			}
			return c.releaseDependents(ctx, tx, []uuid.UUID{lease.ID})
		})
	})
	return c.settled(ctx, lease, n, err, dbsqlc.AttemptOutcomeFailed)
}

// Release gives the job back unfinished, ready again after delay. The attempt does not
// count against the job's retries.
func (c *Client) Release(ctx context.Context, lease drover.Lease, delay time.Duration) error {
	var n int64
	err := c.retryRaces(ctx, func() (err error) {
		n, err = c.queries.ReleaseJob(ctx, c.conn(), dbsqlc.ReleaseJobParams{
			Delay: max(delay, 0), ID: lease.ID, Queue: lease.Queue, Attempt: int32(lease.Attempt), Now: c.clock(),
		})
		return err
	})
	return c.settled(ctx, lease, n, err, dbsqlc.AttemptOutcomeReleased)
}

// Cancel ends the attempt's job for good, without retrying it, and releases the jobs that
// waited for it. Reason, which may be nil, is stored as the job's error.
func (c *Client) Cancel(ctx context.Context, lease drover.Lease, reason json.RawMessage) error {
	if err := checkJSON("reason", reason); err != nil {
		return err
	}
	var n int64
	err := c.retryRaces(ctx, func() error {
		return c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			var err error
			n, err = c.queries.CancelLease(ctx, tx, dbsqlc.CancelLeaseParams{
				Error: reason, ID: lease.ID, Queue: lease.Queue, Attempt: int32(lease.Attempt), Now: c.clock(),
			})
			if err != nil || n == 0 {
				return err
			}
			return c.releaseDependents(ctx, tx, []uuid.UUID{lease.ID})
		})
	})
	return c.settled(ctx, lease, n, err, dbsqlc.AttemptOutcomeCancelled)
}

// settled finishes a settle that changed n rows. When it changed none, the settle still
// succeeds if the same attempt already ended with the same outcome: a retried request whose
// first answer was lost. Only the latest attempt's outcome is kept, so a retry after the job
// was claimed again, or deleted, gets ErrLeaseLost.
func (c *Client) settled(ctx context.Context, lease drover.Lease, n int64, err error, want dbsqlc.AttemptOutcome) error {
	if err != nil || n > 0 {
		return err
	}
	r, err := c.queries.LeaseOutcome(ctx, c.conn(), lease.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: job %s no longer exists", drover.ErrLeaseLost, lease.ID)
	}
	if err != nil {
		return err
	}
	if r.Queue == lease.Queue && int(r.Attempt) == lease.Attempt && r.Outcome != nil && *r.Outcome == want {
		return nil
	}
	return fmt.Errorf("%w: job %s attempt %d", drover.ErrLeaseLost, lease.ID, lease.Attempt)
}
