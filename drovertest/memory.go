// Package drovertest helps test code that uses drover.
package drovertest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
)

// Memory is an in-memory drover.Transport for testing handlers and workers without a
// database, and a sender for testing code that sends jobs. It keeps time with time.Now, so
// it runs on virtual time inside a testing/synctest bubble. It does not retry or schedule:
// a failed or released job stays as its settle left it, and a failed job counts as failed
// for good by the jobs that wait for it.
type Memory struct {
	lease     time.Duration
	timeLimit time.Duration
	queues    map[string]bool

	mu        sync.Mutex
	jobs      map[uuid.UUID]*drover.RawJob
	order     []uuid.UUID
	extendErr error
	fetches   int
	settles   int
	extends   [][]drover.Heartbeat
	// outcomes records how each job's latest attempt ended, so a repeated settle succeeds.
	outcomes map[uuid.UUID]outcome
	unique   map[uuid.UUID]unique
	// dependents lists the jobs waiting for each job, and waiting counts what each waits for.
	dependents map[uuid.UUID][]edge
	waiting    map[uuid.UUID]int
}

type outcome struct {
	attempt int
	settle  string
}

// MemoryConfig configures a Memory. The zero value is ready to use.
type MemoryConfig struct {
	// Lease is every queue's lease. Default 1m.
	Lease time.Duration
	// TimeLimit is every queue's attempt time limit. Default none.
	TimeLimit time.Duration
	// Queues, if set, are the only queues that exist; the rest answer
	// drover.ErrQueueNotFound. Default: every queue exists.
	Queues []string
}

// NewMemory returns an empty Memory.
func NewMemory(cfg MemoryConfig) *Memory {
	if cfg.Lease <= 0 {
		cfg.Lease = time.Minute
	}
	m := &Memory{
		lease: cfg.Lease, timeLimit: cfg.TimeLimit,
		jobs: map[uuid.UUID]*drover.RawJob{}, outcomes: map[uuid.UUID]outcome{},
		unique: map[uuid.UUID]unique{}, dependents: map[uuid.UUID][]edge{}, waiting: map[uuid.UUID]int{},
	}
	if len(cfg.Queues) > 0 {
		m.queues = map[string]bool{}
		for _, q := range cfg.Queues {
			m.queues[q] = true
		}
	}
	return m
}

// exists reports whether the queue exists. m.mu must be held.
func (m *Memory) exists(queue string) error {
	if m.queues != nil && !m.queues[queue] {
		return fmt.Errorf("%w: %q", drover.ErrQueueNotFound, queue)
	}
	return nil
}

var _ drover.Transport = (*Memory)(nil)

// Add queues a ready job and returns its id. Data is encoded as JSON; Add panics if it
// cannot be.
func (m *Memory) Add(queue string, data any) uuid.UUID {
	raw, err := json.Marshal(data)
	if err != nil {
		panic(fmt.Sprintf("drovertest: encoding data: %v", err))
	}
	j := &drover.RawJob{
		ID: uuid.NewV7(), Queue: queue, State: drover.StateAvailable, Data: raw,
		RunAt: time.Now(), CreatedAt: time.Now(),
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	m.order = append(m.order, j.ID)
	return j.ID
}

// Job returns a copy of the job with the id, or nil.
func (m *Memory) Job(id uuid.UUID) *drover.RawJob {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil
	}
	c := *j
	c.Errors = slices.Clone(j.Errors)
	return &c
}

// LoseLease ends the job's current attempt as if its lease had run out and another worker
// had claimed it: the attempt can no longer heartbeat or settle.
func (m *Memory) LoseLease(id uuid.UUID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if j, ok := m.jobs[id]; ok && j.State == drover.StateRunning {
		j.Attempt++
	}
}

// FailExtends makes every Extend return err, until it is called with nil.
func (m *Memory) FailExtends(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.extendErr = err
}

// Extends returns the heartbeats of each Extend call so far.
func (m *Memory) Extends() [][]drover.Heartbeat {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.extends)
}

// Settles counts calls of Complete, Fail, Release and Cancel, whatever their outcome.
func (m *Memory) Settles() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.settles
}

// Fetches counts Fetch calls.
func (m *Memory) Fetches() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fetches
}

// Fetch implements drover.Transport, in the order jobs were added.
func (m *Memory) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetches++
	if err := m.exists(queue); err != nil {
		return nil, err
	}
	now := time.Now()
	var out []*drover.RawJob
	for _, id := range m.order {
		if len(out) == limit {
			break
		}
		j := m.jobs[id]
		if j.Queue != queue || j.State != drover.StateAvailable {
			continue
		}
		j.State = drover.StateRunning
		j.Attempt++
		j.AttemptedAt = now
		j.AttemptedBy = drover.WorkerID(ctx)
		j.LeaseExpiresAt = now.Add(m.lease)
		j.DeadlineAt = time.Time{}
		if m.timeLimit > 0 {
			j.DeadlineAt = now.Add(m.timeLimit)
			j.LeaseExpiresAt = earlier(j.LeaseExpiresAt, j.DeadlineAt)
		}
		c := *j
		c.Errors = slices.Clone(j.Errors)
		out = append(out, &c)
	}
	return out, nil
}

// Extend implements drover.Transport.
func (m *Memory) Extend(_ context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.extends = append(m.extends, slices.Clone(beats))
	if m.extendErr != nil {
		return nil, m.extendErr
	}
	now := time.Now()
	out := make([]drover.Extension, len(beats))
	for i, hb := range beats {
		out[i].Lease = hb.Lease
		j := m.holding(hb.Lease)
		if j == nil {
			continue
		}
		j.LeaseExpiresAt = now.Add(m.lease)
		if !j.DeadlineAt.IsZero() {
			j.LeaseExpiresAt = earlier(j.LeaseExpiresAt, j.DeadlineAt)
		}
		if hb.Progress != nil {
			j.Progress = hb.Progress
		}
		if left := j.LeaseExpiresAt.Sub(now); left > 0 {
			out[i].Held = true
			out[i].LeaseLeft = left
			if !j.DeadlineAt.IsZero() {
				out[i].DeadlineLeft = j.DeadlineAt.Sub(now)
			}
		}
	}
	return out, nil
}

// holding returns the job if the lease's attempt still holds it. m.mu must be held.
func (m *Memory) holding(l drover.Lease) *drover.RawJob {
	j, ok := m.jobs[l.ID]
	if !ok || j.Queue != l.Queue || j.Attempt != l.Attempt || j.State != drover.StateRunning {
		return nil
	}
	return j
}

func (m *Memory) settle(l drover.Lease, name string, apply func(*drover.RawJob)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.settles++
	j := m.holding(l)
	if j == nil {
		if j, ok := m.jobs[l.ID]; ok && j.Queue == l.Queue && j.Attempt == l.Attempt && m.outcomes[l.ID] == (outcome{l.Attempt, name}) {
			return nil
		}
		return fmt.Errorf("%w: job %s attempt %d", drover.ErrLeaseLost, l.ID, l.Attempt)
	}
	j.LeaseExpiresAt = time.Time{}
	m.outcomes[l.ID] = outcome{l.Attempt, name}
	apply(j)
	if j.State.Finished() {
		m.finished([]*drover.RawJob{j}, time.Now())
	}
	return nil
}

// Complete implements drover.Transport.
func (m *Memory) Complete(_ context.Context, l drover.Lease, output json.RawMessage) error {
	return m.settle(l, "complete", func(j *drover.RawJob) {
		j.State, j.Output, j.FinishedAt = drover.StateCompleted, output, time.Now()
	})
}

// Fail implements drover.Transport. The job is left failed, and RunAt records when it
// would retry.
func (m *Memory) Fail(_ context.Context, l drover.Lease, f drover.Failure) error {
	return m.settle(l, "fail", func(j *drover.RawJob) {
		j.State, j.Error, j.Failures, j.FinishedAt = drover.StateFailed, f.Error, j.Failures+1, time.Now()
		j.Errors = append(j.Errors, drover.AttemptError{Attempt: j.Attempt, At: j.FinishedAt, Worker: j.AttemptedBy, Error: f.Error})
		j.RunAt = time.Now().Add(f.RetryAfter)
	})
}

// Release implements drover.Transport. A job released with no delay is ready again.
func (m *Memory) Release(_ context.Context, l drover.Lease, delay time.Duration) error {
	return m.settle(l, "release", func(j *drover.RawJob) {
		j.State, j.RunAt = drover.StateAvailable, time.Now().Add(delay)
		if delay > 0 {
			j.State = drover.StateScheduled
		}
	})
}

// Cancel implements drover.Transport.
func (m *Memory) Cancel(_ context.Context, l drover.Lease, reason json.RawMessage) error {
	return m.settle(l, "cancel", func(j *drover.RawJob) {
		j.State, j.Error, j.FinishedAt = drover.StateCancelled, reason, time.Now()
	})
}

func earlier(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// Depth counts the queue's ready and running jobs.
func (m *Memory) Depth(_ context.Context, queue string) (drover.Depth, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.exists(queue); err != nil {
		return drover.Depth{}, err
	}
	var d drover.Depth
	for _, j := range m.jobs {
		if j.Queue != queue {
			continue
		}
		switch j.State {
		case drover.StateAvailable:
			d.Available++
		case drover.StateRunning:
			d.Running++
		}
	}
	return d, nil
}
