package droverpg

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/invalid"
	"github.com/shutthegoatup/drover/internal/pgdb"
)

// Attempt is one ended attempt of a job in a queue with QueueConfig.History.
type Attempt struct {
	Attempt   int
	StartedAt time.Time
	EndedAt   time.Time
	Outcome   drover.Outcome
	Worker    string
	Error     json.RawMessage
	// Log is what its handler logged through Logger(ctx), up to WorkerConfig.MaxLog.
	Log string
}

// AttemptLog returns what an attempt of the job has logged so far, as of its worker's last
// heartbeat: for an attempt still running, which Attempts does not list.
func (c *Client) AttemptLog(ctx context.Context, id uuid.UUID, attempt int) (string, error) {
	return c.queries.AttemptLog(ctx, c.conn(), dbsqlc.AttemptLogParams{JobID: id, Attempt: int32(attempt)})
}

// Attempts returns the job's ended attempts, first first. It is empty for a job whose queue
// keeps no history, and for attempts that ended before it was turned on.
func (c *Client) Attempts(ctx context.Context, id uuid.UUID) ([]Attempt, error) {
	rows, err := c.queries.JobAttempts(ctx, c.conn(), id)
	if err != nil {
		return nil, err
	}
	out := make([]Attempt, len(rows))
	for i, r := range rows {
		out[i] = Attempt{
			Attempt:   int(r.Attempt),
			StartedAt: r.StartedAt,
			EndedAt:   r.EndedAt,
			Outcome:   drover.Outcome(r.Outcome),
			Worker:    deref(r.Worker),
			Error:     r.Error,
			Log:       r.Log,
		}
	}
	return out, nil
}

func rawJob(r dbsqlc.Job) *drover.RawJob {
	j := &drover.RawJob{
		ID:             r.ID,
		Queue:          r.Queue,
		State:          drover.State(r.State),
		Data:           json.RawMessage(r.Data),
		Priority:       int(r.Priority),
		RunAt:          r.RunAt,
		Attempt:        int(r.Attempt),
		Failures:       int(r.Failures),
		MaxAttempts:    int(deref(r.MaxAttempts)),
		Key:            deref(r.Key),
		Group:          r.GroupKey,
		DependsOn:      r.DependsOn,
		CreatedAt:      r.CreatedAt,
		AttemptedAt:    deref(r.AttemptedAt),
		AttemptedBy:    deref(r.AttemptedBy),
		DeadlineAt:     deref(r.DeadlineAt),
		LeaseExpiresAt: deref(r.LeaseExpiresAt),
		FinishedAt:     deref(r.FinishedAt),
		Progress:       json.RawMessage(r.Progress),
		Output:         json.RawMessage(r.Output),
		Error:          json.RawMessage(r.Error),
		Errors:         attemptErrors(r.Errors),
		Trace:          json.RawMessage(r.Trace),
	}
	if r.OriginID != nil {
		j.Origin = &drover.Origin{
			ID: *r.OriginID, Queue: deref(r.OriginQueue), Error: json.RawMessage(r.OriginError),
			Errors: attemptErrors(r.OriginErrors),
		}
	}
	return j
}

// attemptErrors decodes what only FailJobs writes, so it cannot fail but on a corrupt row.
// A failure without an error is stored as null, which reads back as none, as Job.Error does.
func attemptErrors(raw []byte) []drover.AttemptError {
	var errs []drover.AttemptError
	_ = json.Unmarshal(raw, &errs)
	for i := range errs {
		if string(errs[i].Error) == "null" {
			errs[i].Error = nil
		}
	}
	return errs
}

func rawJobs(rows []dbsqlc.Job) []*drover.RawJob {
	jobs := make([]*drover.RawJob, len(rows))
	for i, r := range rows {
		jobs[i] = rawJob(r)
	}
	return jobs
}

// GetJob returns the job with the id.
func (c *Client) GetJob(ctx context.Context, id uuid.UUID) (*drover.RawJob, error) {
	r, err := c.queries.GetJob(ctx, c.conn(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", drover.ErrJobNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	return rawJob(r), nil
}

// JobsByKey returns the queue's jobs that hold the dedupe key, oldest first.
func (c *Client) JobsByKey(ctx context.Context, queue, key string) ([]*drover.RawJob, error) {
	rows, err := c.queries.JobsByKey(ctx, c.conn(), dbsqlc.JobsByKeyParams{Queue: queue, Key: key})
	if err != nil {
		return nil, err
	}
	return rawJobs(rows), nil
}

// CancelJob cancels the job unless it has finished, releases the jobs that waited for it,
// and returns it. A running job's worker finds out at its next heartbeat.
func (c *Client) CancelJob(ctx context.Context, id uuid.UUID) (*drover.RawJob, error) {
	var job *drover.RawJob
	err := c.conn().InTx(ctx, func(tx pgdb.Conn) error {
		r, err := c.queries.CancelJob(ctx, tx, dbsqlc.CancelJobParams{ID: id, Now: c.clock()})
		if err != nil {
			return err
		}
		job = rawJob(r)
		return c.releaseDependents(ctx, tx, []uuid.UUID{id})
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return c.GetJob(ctx, id)
	}
	if err != nil {
		return nil, err
	}
	return job, nil
}

// CompleteJob completes the job unless it has finished, and returns it: for work done without
// a lease, such as a job its sender ended up doing itself. A running job's worker finds out at
// its next heartbeat, and its settle returns ErrLeaseLost.
func (c *Client) CompleteJob(ctx context.Context, id uuid.UUID, output json.RawMessage) (*drover.RawJob, error) {
	if err := checkJSON("output", output); err != nil {
		return nil, err
	}
	var job *drover.RawJob
	err := c.conn().InTx(ctx, func(tx pgdb.Conn) error {
		r, err := c.queries.CompleteJobByID(ctx, tx, dbsqlc.CompleteJobByIDParams{ID: id, Output: output, Now: c.clock()})
		if err != nil {
			return err
		}
		job = rawJob(r)
		return c.releaseDependents(ctx, tx, []uuid.UUID{id})
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return c.GetJob(ctx, id)
	}
	if err != nil {
		return nil, err
	}
	return job, nil
}

// RetryJob makes a failed or cancelled job ready again, with at least one more attempt, and
// returns it. It returns ErrDuplicate if a newer job holds the job's key. A job that was
// cancelled while it waited, whether by CancelJob or because a job it depended on did not
// complete, runs without waiting again.
func (c *Client) RetryJob(ctx context.Context, id uuid.UUID) (*drover.RawJob, error) {
	r, err := c.queries.RetryJob(ctx, c.conn(), dbsqlc.RetryJobParams{ID: id, Now: c.clock()})
	switch {
	case pgCode(err) == uniqueViolation:
		return nil, fmt.Errorf("%w: job %s", drover.ErrDuplicate, id)
	case errors.Is(err, pgx.ErrNoRows):
		j, err := c.GetJob(ctx, id)
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: job %s is %s, not failed or cancelled", drover.ErrJobState, id, j.State)
	case err != nil:
		return nil, err
	}
	return rawJob(r), nil
}

// SetPriority changes the priority of a job that has not finished, and returns it: a
// ready job takes its new place among the queue's ready jobs at once, and a running one
// keeps it for any retry. Higher runs first, as with Priority.
func (c *Client) SetPriority(ctx context.Context, id uuid.UUID, priority int) (*drover.RawJob, error) {
	if priority < math.MinInt32 || priority > math.MaxInt32 {
		return nil, invalid.Errorf("drover: priority %d out of range", priority)
	}
	r, err := c.queries.SetJobPriority(ctx, c.conn(), dbsqlc.SetJobPriorityParams{ID: id, Priority: int32(priority)})
	if errors.Is(err, pgx.ErrNoRows) {
		j, err := c.GetJob(ctx, id)
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: job %s has finished: it is %s", drover.ErrJobState, id, j.State)
	}
	if err != nil {
		return nil, err
	}
	return rawJob(r), nil
}

// Depth counts the queue's ready and running jobs, for scaling workers.
func (c *Client) Depth(ctx context.Context, queue string) (drover.Depth, error) {
	r, err := c.queries.Depth(ctx, c.conn(), dbsqlc.DepthParams{Queue: queue, Cap: int32(c.depthCap)})
	if err != nil {
		return drover.Depth{}, err
	}
	if !r.QueueExists {
		return drover.Depth{}, fmt.Errorf("%w: %q", drover.ErrQueueNotFound, queue)
	}
	return drover.Depth{Available: int(r.Available), Running: int(r.Running)}, nil
}

// ListOptions pages through ListJobs.
type ListOptions struct {
	// Limit is the most jobs in a page. Default 100.
	Limit int
	// After is the Next of the previous page.
	After string
}

// Page is one page of ListJobs.
type Page struct {
	Jobs []*drover.RawJob
	// Next continues after this page; it is empty after the last.
	Next string
}

type cursor struct {
	Priority int       `json:"p"`
	At       time.Time `json:"t"`
	ID       uuid.UUID `json:"id"`
}

// ListJobs pages through the queue's jobs in one state. Ready jobs come in the order
// workers take them, scheduled ones by run time, pending and running ones by id and
// finished ones by when they finished. Listing scheduled jobs reads past every queue's deferred jobs.
func (c *Client) ListJobs(ctx context.Context, queue string, state drover.State, opts ListOptions) (*Page, error) {
	limit := opts.Limit
	if limit == 0 {
		limit = 100
	}
	if limit < 0 || limit > math.MaxInt32 {
		return nil, invalid.Errorf("drover: limit %d out of range", limit)
	}
	after := cursor{Priority: math.MaxInt32}
	if opts.After != "" {
		raw, err := base64.RawURLEncoding.DecodeString(opts.After)
		if err == nil {
			err = json.Unmarshal(raw, &after)
		}
		if err != nil {
			return nil, invalid.Errorf("drover: bad page cursor: %w", err)
		}
	}
	var (
		rows []dbsqlc.Job
		err  error
	)
	db, n := c.conn(), int32(limit)
	switch state {
	case drover.StateAvailable:
		rows, err = c.queries.ListAvailable(ctx, db, dbsqlc.ListAvailableParams{
			Queue: queue, AfterPriority: int32(after.Priority), AfterRunAt: after.At, AfterID: after.ID, Max: n,
		})
	case drover.StateScheduled:
		rows, err = c.queries.ListScheduled(ctx, db, dbsqlc.ListScheduledParams{
			Queue: queue, AfterRunAt: after.At, AfterID: after.ID, Max: n,
		})
	case drover.StatePending:
		rows, err = c.queries.ListPending(ctx, db, dbsqlc.ListPendingParams{Queue: queue, AfterID: after.ID, Max: n})
	case drover.StateRunning:
		rows, err = c.queries.ListRunning(ctx, db, dbsqlc.ListRunningParams{Queue: queue, AfterID: after.ID, Max: n})
	case drover.StateCompleted, drover.StateFailed, drover.StateCancelled:
		rows, err = c.queries.ListFinished(ctx, db, dbsqlc.ListFinishedParams{
			Queue: queue, State: dbsqlc.JobState(state), AfterFinishedAt: after.At, AfterID: after.ID, Max: n,
		})
	default:
		return nil, invalid.Errorf("drover: unknown state %q", state)
	}
	if err != nil {
		return nil, err
	}
	page := &Page{Jobs: rawJobs(rows)}
	if len(rows) == limit {
		last := rows[len(rows)-1]
		next := cursor{Priority: int(last.Priority), ID: last.ID}
		switch state {
		case drover.StateAvailable, drover.StateScheduled:
			next.At = last.RunAt
		case drover.StateCompleted, drover.StateFailed, drover.StateCancelled:
			next.At = deref(last.FinishedAt)
		}
		raw, err := json.Marshal(next)
		if err != nil {
			return nil, err
		}
		page.Next = base64.RawURLEncoding.EncodeToString(raw)
	}
	return page, nil
}
