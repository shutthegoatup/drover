package drover

import (
	"encoding/json"
	"fmt"
	"time"
	"uuid"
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
		Key: j.Key, Group: j.Group, DependsOn: j.DependsOn, CreatedAt: j.CreatedAt, AttemptedAt: j.AttemptedAt, AttemptedBy: j.AttemptedBy, DeadlineAt: j.DeadlineAt,
		LeaseExpiresAt: j.LeaseExpiresAt, FinishedAt: j.FinishedAt, Progress: j.Progress,
		Output: j.Output, Error: j.Error, Errors: j.Errors, Trace: j.Trace, Origin: j.Origin,
	}, nil
}

// Depth counts a queue's ready and running jobs, each up to Config.DepthCap.
type Depth struct {
	Available int
	Running   int
}
