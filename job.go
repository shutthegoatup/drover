package drover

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

	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

// State is where a job is in its life.
type State string

const (
	// StatePending waits for the jobs it was sent to wait for; see DependsOn.
	StatePending State = "pending"
	// StateScheduled waits for its run time: a deferred send, or a retry after its delay.
	StateScheduled State = "scheduled"
	// StateAvailable is ready for a worker.
	StateAvailable State = "available"
	// StateRunning is leased to a worker.
	StateRunning State = "running"
	// StateCompleted finished successfully.
	StateCompleted State = "completed"
	// StateFailed spent its attempts.
	StateFailed State = "failed"
	// StateCancelled was cancelled.
	StateCancelled State = "cancelled"
)

// Finished reports whether the state is final.
func (s State) Finished() bool {
	return s == StateCompleted || s == StateFailed || s == StateCancelled
}

// Job is a job with its payload decoded as T. RawJob leaves the payload as JSON.
type Job[T any] struct {
	ID       uuid.UUID
	Queue    string
	State    State
	Data     T
	Priority int
	// RunAt is when the job became, or becomes, ready.
	RunAt time.Time
	// Attempt counts the job's claims; while it runs, it numbers the current one.
	Attempt  int
	Failures int
	// MaxAttempts is the job's own retry budget; zero means the queue's.
	MaxAttempts int
	// Key is the job's dedupe key, if it has one.
	Key string
	// Tags are the job's tags, in the order sent; see Tags.
	Tags []string
	// Group is the job's group, if it has one; see Group.
	Group string
	// DependsOn lists the jobs the job was sent to wait for, by DependsOn or AfterFinished.
	DependsOn []uuid.UUID
	CreatedAt time.Time
	// AttemptedAt is when the latest attempt began.
	AttemptedAt time.Time
	// AttemptedBy is the worker that claimed the latest attempt (WorkerConfig.ID), if it
	// named itself.
	AttemptedBy string
	// History reports that the job's queue keeps history, so its handler's log is kept. Only
	// Fetch sets it.
	History bool
	// DeadlineAt is when the latest attempt's time limit runs out; zero without one.
	DeadlineAt time.Time
	// LeaseExpiresAt is when the running attempt loses the job without a heartbeat.
	LeaseExpiresAt time.Time
	FinishedAt     time.Time
	Progress       json.RawMessage
	Output         json.RawMessage
	// Error is the latest failed attempt's error, or why the job was cancelled.
	Error json.RawMessage
	// Errors is the error of each failed attempt, oldest first.
	Errors []AttemptError
	Trace  json.RawMessage
	// Origin is set on a job in a dead-letter queue.
	Origin *Origin
}

// RawJob is a job whose payload is left as JSON.
type RawJob = Job[json.RawMessage]

// Origin is the job whose attempts ran out, recorded on its copy in a dead-letter queue.
type Origin struct {
	ID    uuid.UUID
	Queue string
	// Error is the error of the origin's last attempt.
	Error json.RawMessage
	// Errors is the error of each of the origin's failed attempts, oldest first.
	Errors []AttemptError
}

// AttemptError is the error of one failed attempt: one its handler failed, or whose lease
// or time limit ran out.
type AttemptError struct {
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
	// Worker is the worker that held the attempt, if it named itself.
	Worker string          `json:"worker"`
	Error  json.RawMessage `json:"error"`
}

// Attempt is one ended attempt of a job in a queue with QueueConfig.History.
type Attempt struct {
	Attempt   int
	StartedAt time.Time
	EndedAt   time.Time
	Outcome   Outcome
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
			Outcome:   Outcome(r.Outcome),
			Worker:    deref(r.Worker),
			Error:     r.Error,
			Log:       r.Log,
		}
	}
	return out, nil
}

// Lease identifies an attempt: the job, and which claim of it. Every settle names one, and
// succeeds only while that attempt still holds the job.
type Lease struct {
	Queue   string
	ID      uuid.UUID
	Attempt int
}

// Lease returns the lease of the job's current attempt.
func (j *Job[T]) Lease() Lease { return Lease{Queue: j.Queue, ID: j.ID, Attempt: j.Attempt} }

// Decode returns the job with its payload decoded as T.
func Decode[T any](j *RawJob) (*Job[T], error) {
	var data T
	if err := json.Unmarshal(j.Data, &data); err != nil {
		return nil, fmt.Errorf("drover: job %s: decoding data: %w", j.ID, err)
	}
	return &Job[T]{
		ID: j.ID, Queue: j.Queue, State: j.State, Data: data, Priority: j.Priority,
		RunAt: j.RunAt, Attempt: j.Attempt, Failures: j.Failures, MaxAttempts: j.MaxAttempts,
		Key: j.Key, Tags: j.Tags, Group: j.Group, DependsOn: j.DependsOn, CreatedAt: j.CreatedAt, AttemptedAt: j.AttemptedAt, AttemptedBy: j.AttemptedBy, DeadlineAt: j.DeadlineAt,
		LeaseExpiresAt: j.LeaseExpiresAt, FinishedAt: j.FinishedAt, Progress: j.Progress,
		Output: j.Output, Error: j.Error, Errors: j.Errors, Trace: j.Trace, Origin: j.Origin,
	}, nil
}

func rawJob(r dbsqlc.Job) *RawJob {
	j := &RawJob{
		ID:             r.ID,
		Queue:          r.Queue,
		State:          State(r.State),
		Data:           json.RawMessage(r.Data),
		Priority:       int(r.Priority),
		RunAt:          r.RunAt,
		Attempt:        int(r.Attempt),
		Failures:       int(r.Failures),
		MaxAttempts:    int(deref(r.MaxAttempts)),
		Key:            deref(r.Key),
		Tags:           r.Tags,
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
		j.Origin = &Origin{
			ID: *r.OriginID, Queue: deref(r.OriginQueue), Error: json.RawMessage(r.OriginError),
			Errors: attemptErrors(r.OriginErrors),
		}
	}
	return j
}

// attemptErrors decodes what only FailJobs writes, so it cannot fail but on a corrupt row.
// A failure without an error is stored as null, which reads back as none, as Job.Error does.
func attemptErrors(raw []byte) []AttemptError {
	var errs []AttemptError
	_ = json.Unmarshal(raw, &errs)
	for i := range errs {
		if string(errs[i].Error) == "null" {
			errs[i].Error = nil
		}
	}
	return errs
}

func rawJobs(rows []dbsqlc.Job) []*RawJob {
	jobs := make([]*RawJob, len(rows))
	for i, r := range rows {
		jobs[i] = rawJob(r)
	}
	return jobs
}

// GetJob returns the job with the id.
func (c *Client) GetJob(ctx context.Context, id uuid.UUID) (*RawJob, error) {
	r, err := c.queries.GetJob(ctx, c.conn(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", ErrJobNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	return rawJob(r), nil
}

// JobsByKey returns the queue's jobs that hold the dedupe key, oldest first.
func (c *Client) JobsByKey(ctx context.Context, queue, key string) ([]*RawJob, error) {
	rows, err := c.queries.JobsByKey(ctx, c.conn(), dbsqlc.JobsByKeyParams{Queue: queue, Key: key})
	if err != nil {
		return nil, err
	}
	return rawJobs(rows), nil
}

// CancelJob cancels the job unless it has finished, releases the jobs that waited for it,
// and returns it. A running job's worker finds out at its next heartbeat.
func (c *Client) CancelJob(ctx context.Context, id uuid.UUID) (*RawJob, error) {
	var job *RawJob
	err := c.inTx(ctx, func(tx templated) error {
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
func (c *Client) CompleteJob(ctx context.Context, id uuid.UUID, output json.RawMessage) (*RawJob, error) {
	if err := checkJSON("output", output); err != nil {
		return nil, err
	}
	var job *RawJob
	err := c.inTx(ctx, func(tx templated) error {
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
func (c *Client) RetryJob(ctx context.Context, id uuid.UUID) (*RawJob, error) {
	r, err := c.queries.RetryJob(ctx, c.conn(), dbsqlc.RetryJobParams{ID: id, Now: c.clock()})
	switch {
	case pgCode(err) == uniqueViolation:
		return nil, fmt.Errorf("%w: job %s", ErrDuplicate, id)
	case errors.Is(err, pgx.ErrNoRows):
		j, err := c.GetJob(ctx, id)
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: job %s is %s, not failed or cancelled", ErrJobState, id, j.State)
	case err != nil:
		return nil, err
	}
	return rawJob(r), nil
}

// SetPriority changes the priority of a job that has not finished, and returns it: a
// ready job takes its new place among the queue's ready jobs at once, and a running one
// keeps it for any retry. Higher runs first, as with Priority.
func (c *Client) SetPriority(ctx context.Context, id uuid.UUID, priority int) (*RawJob, error) {
	if priority < math.MinInt32 || priority > math.MaxInt32 {
		return nil, invalidf("drover: priority %d out of range", priority)
	}
	r, err := c.queries.SetJobPriority(ctx, c.conn(), dbsqlc.SetJobPriorityParams{ID: id, Priority: int32(priority)})
	if errors.Is(err, pgx.ErrNoRows) {
		j, err := c.GetJob(ctx, id)
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: job %s has finished: it is %s", ErrJobState, id, j.State)
	}
	if err != nil {
		return nil, err
	}
	return rawJob(r), nil
}

// Depth counts a queue's ready and running jobs, each up to Config.DepthCap.
type Depth struct {
	Available int
	Running   int
}

// Depth counts the queue's ready and running jobs, for scaling workers.
func (c *Client) Depth(ctx context.Context, queue string) (Depth, error) {
	r, err := c.queries.Depth(ctx, c.conn(), dbsqlc.DepthParams{Queue: queue, Cap: int32(c.depthCap)})
	if err != nil {
		return Depth{}, err
	}
	if !r.QueueExists {
		return Depth{}, fmt.Errorf("%w: %q", ErrQueueNotFound, queue)
	}
	return Depth{Available: int(r.Available), Running: int(r.Running)}, nil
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
	Jobs []*RawJob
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
func (c *Client) ListJobs(ctx context.Context, queue string, state State, opts ListOptions) (*Page, error) {
	limit := opts.Limit
	if limit == 0 {
		limit = 100
	}
	if limit < 0 || limit > math.MaxInt32 {
		return nil, invalidf("drover: limit %d out of range", limit)
	}
	after := cursor{Priority: math.MaxInt32}
	if opts.After != "" {
		raw, err := base64.RawURLEncoding.DecodeString(opts.After)
		if err == nil {
			err = json.Unmarshal(raw, &after)
		}
		if err != nil {
			return nil, invalidf("drover: bad page cursor: %w", err)
		}
	}
	var (
		rows []dbsqlc.Job
		err  error
	)
	db, n := c.conn(), int32(limit)
	switch state {
	case StateAvailable:
		rows, err = c.queries.ListAvailable(ctx, db, dbsqlc.ListAvailableParams{
			Queue: queue, AfterPriority: int32(after.Priority), AfterRunAt: after.At, AfterID: after.ID, Max: n,
		})
	case StateScheduled:
		rows, err = c.queries.ListScheduled(ctx, db, dbsqlc.ListScheduledParams{
			Queue: queue, AfterRunAt: after.At, AfterID: after.ID, Max: n,
		})
	case StatePending:
		rows, err = c.queries.ListPending(ctx, db, dbsqlc.ListPendingParams{Queue: queue, AfterID: after.ID, Max: n})
	case StateRunning:
		rows, err = c.queries.ListRunning(ctx, db, dbsqlc.ListRunningParams{Queue: queue, AfterID: after.ID, Max: n})
	case StateCompleted, StateFailed, StateCancelled:
		rows, err = c.queries.ListFinished(ctx, db, dbsqlc.ListFinishedParams{
			Queue: queue, State: dbsqlc.JobState(state), AfterFinishedAt: after.At, AfterID: after.ID, Max: n,
		})
	default:
		return nil, invalidf("drover: unknown state %q", state)
	}
	if err != nil {
		return nil, err
	}
	page := &Page{Jobs: rawJobs(rows)}
	if len(rows) == limit {
		last := rows[len(rows)-1]
		next := cursor{Priority: int(last.Priority), ID: last.ID}
		switch state {
		case StateAvailable, StateScheduled:
			next.At = last.RunAt
		case StateCompleted, StateFailed, StateCancelled:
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
