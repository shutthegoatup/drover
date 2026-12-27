package droverpg

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/invalid"
	"github.com/shutthegoatup/drover/internal/pgdb"
)

// JobFilter selects the jobs of one queue that CancelJobs or RetryJobs changes.
type JobFilter struct {
	// Queue is the jobs' queue. Required.
	Queue string
	// States narrows the jobs to those in these states. Default every state the operation
	// applies to.
	States []drover.State
	// Key, if set, narrows them to those holding this dedupe key.
	Key string
	// CreatedBefore, if set, narrows them to those sent before it.
	CreatedBefore time.Time
}

// CancelJobs cancels the queue's unfinished jobs that match the filter, as CancelJob would
// cancel each, and returns how many it cancelled; the jobs that waited for them and were
// cancelled with them are not counted. It meets only jobs sent before it began.
//
// It walks the queue's jobs in each state as ListJobs lists them, a page of 1000 at a time,
// and cancels the matching jobs of each page in a transaction of its own (a savepoint in the
// caller's), so it costs time in proportion to the jobs it reads, not to the job table: the
// queue's jobs in those states, and every queue's scheduled jobs if it walks those. Key and
// CreatedBefore narrow what it changes, not what it reads. A job that changes state while it
// walks can be missed: one whose attempt fails while it walks running jobs, say. If it fails
// or ctx ends, the pages before stay cancelled, and the count includes them.
func (c *Client) CancelJobs(ctx context.Context, f JobFilter) (int, error) {
	states, err := f.states("CancelJobs", drover.StatePending, drover.StateScheduled, drover.StateAvailable, drover.StateRunning)
	if err != nil {
		return 0, err
	}
	return c.bulk(ctx, f, states, func(ids []uuid.UUID) (int, error) {
		var cancelled []uuid.UUID
		err := c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			var err error
			cancelled, err = c.queries.CancelJobs(ctx, tx, dbsqlc.CancelJobsParams{ID: ids, States: stateNames(states), Now: c.clock()})
			if err != nil {
				return err
			}
			return c.releaseDependents(ctx, tx, cancelled)
		})
		if err != nil {
			return 0, err
		}
		return len(cancelled), nil
	})
}

// RetryJobs makes the queue's failed and cancelled jobs that match the filter ready again,
// as RetryJob would each, and returns how many it retried. A job whose key a newer job
// holds is left as it is, where RetryJob would return ErrDuplicate. It meets only jobs that
// finished before it began, so a job that fails again while it runs is not retried twice.
// It walks the jobs as CancelJobs does, with the same costs.
func (c *Client) RetryJobs(ctx context.Context, f JobFilter) (int, error) {
	states, err := f.states("RetryJobs", drover.StateFailed, drover.StateCancelled)
	if err != nil {
		return 0, err
	}
	retry := func(ids []uuid.UUID) (int, error) {
		var retried []uuid.UUID
		err := c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			var err error
			retried, err = c.queries.RetryJobs(ctx, tx, dbsqlc.RetryJobsParams{ID: ids, States: stateNames(states), Now: c.clock()})
			return err
		})
		return len(retried), err
	}
	return c.bulk(ctx, f, states, func(ids []uuid.UUID) (int, error) {
		n, err := retry(ids)
		if pgCode(err) != uniqueViolation {
			return n, err
		}
		// One of the page's jobs, or two of them, would take a key that another holds: retry
		// them one by one, so that only the ones RetryJob would refuse are left.
		n = 0
		for _, id := range ids {
			one, err := retry([]uuid.UUID{id})
			if pgCode(err) == uniqueViolation {
				continue
			}
			if err != nil {
				return n, err
			}
			n += one
		}
		return n, nil
	})
}

// states returns the filter's states, in the order the walk takes them: that of allowed,
// which is the order a job moves through them, so that a job that moves on while the walk
// goes is still met in its new state.
func (f JobFilter) states(op string, allowed ...drover.State) ([]drover.State, error) {
	if len(f.States) == 0 {
		return allowed, nil
	}
	for _, s := range f.States {
		if !slices.Contains(allowed, s) {
			return nil, invalid.Errorf("drover: %s does not apply to %q jobs", op, s)
		}
	}
	return slices.DeleteFunc(slices.Clone(allowed), func(s drover.State) bool { return !slices.Contains(f.States, s) }), nil
}

func stateNames(states []drover.State) []string {
	names := make([]string, len(states))
	for i, s := range states {
		names[i] = string(s)
	}
	return names
}

// walked is a job as a bulk operation's walk reads it: enough to match it against a filter
// and to continue after it.
type walked struct {
	ID         uuid.UUID
	Key        *string
	CreatedAt  time.Time
	Priority   int32
	RunAt      time.Time
	FinishedAt *time.Time
}

// bulk walks the queue's jobs in each state a page at a time, and applies op to the jobs of
// each page that match the filter, returning the sum of what op counts.
func (c *Client) bulk(ctx context.Context, f JobFilter, states []drover.State, op func(ids []uuid.UUID) (int, error)) (int, error) {
	if f.Queue == "" {
		return 0, invalid.Errorf("drover: JobFilter.Queue is empty")
	}
	if _, err := c.Queue(ctx, f.Queue); err != nil {
		return 0, err
	}
	until, err := c.startTime(ctx)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, state := range states {
		after := walked{Priority: math.MaxInt32}
		for {
			page, err := c.walk(ctx, f.Queue, state, after, until)
			if err != nil {
				return total, err
			}
			var ids []uuid.UUID
			for _, j := range page {
				if f.matches(j, until) {
					ids = append(ids, j.ID)
				}
			}
			if len(ids) > 0 {
				n, err := op(ids)
				total += n
				if err != nil {
					return total, err
				}
			}
			if len(page) < c.bulkPage {
				break
			}
			after = page[len(page)-1]
		}
	}
	return total, nil
}

func (f JobFilter) matches(j walked, until time.Time) bool {
	return !j.CreatedAt.After(until) &&
		(f.Key == "" || deref(j.Key) == f.Key) &&
		(f.CreatedBefore.IsZero() || j.CreatedAt.Before(f.CreatedBefore))
}

// startTime returns the time a bulk operation began, by the clock its statements read.
func (c *Client) startTime(ctx context.Context) (time.Time, error) {
	if t := c.clock(); t != nil {
		return *t, nil
	}
	return c.queries.DatabaseNow(ctx, c.conn())
}

// walk returns the page of the queue's jobs in the state after the given one, in the order
// ListJobs lists them. A walk of finished jobs stops at those that finished after until.
func (c *Client) walk(ctx context.Context, queue string, state drover.State, after walked, until time.Time) ([]walked, error) {
	db, n := c.conn(), int32(c.bulkPage)
	switch state {
	case drover.StatePending:
		return walkedRows(c.queries.WalkPending(ctx, db, dbsqlc.WalkPendingParams{Queue: queue, AfterID: after.ID, Max: n}))
	case drover.StateScheduled:
		return walkedRows(c.queries.WalkScheduled(ctx, db, dbsqlc.WalkScheduledParams{
			Queue: queue, AfterRunAt: after.RunAt, AfterID: after.ID, Max: n,
		}))
	case drover.StateAvailable:
		return walkedRows(c.queries.WalkAvailable(ctx, db, dbsqlc.WalkAvailableParams{
			Queue: queue, AfterPriority: after.Priority, AfterRunAt: after.RunAt, AfterID: after.ID, Max: n,
		}))
	case drover.StateRunning:
		return walkedRows(c.queries.WalkRunning(ctx, db, dbsqlc.WalkRunningParams{Queue: queue, AfterID: after.ID, Max: n}))
	case drover.StateCompleted, drover.StateFailed, drover.StateCancelled:
		return walkedRows(c.queries.WalkFinished(ctx, db, dbsqlc.WalkFinishedParams{
			Queue: queue, State: dbsqlc.JobState(state), AfterFinishedAt: deref(after.FinishedAt), AfterID: after.ID,
			Until: until, Max: n,
		}))
	}
	return nil, fmt.Errorf("drover: no walk of %s jobs", state)
}

type walkRow interface {
	dbsqlc.WalkPendingRow | dbsqlc.WalkScheduledRow | dbsqlc.WalkAvailableRow | dbsqlc.WalkRunningRow | dbsqlc.WalkFinishedRow
}

func walkedRows[R walkRow](rows []R, err error) ([]walked, error) {
	out := make([]walked, len(rows))
	for i, r := range rows {
		out[i] = walked(r)
	}
	return out, err
}
