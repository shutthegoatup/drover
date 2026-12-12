// Package drovertest helps test code that uses drover.
package drovertest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/groupturn"
)

// Memory is an in-memory drover.Transport for testing handlers and workers without a
// database, and a sender for testing code that sends jobs. It keeps time with time.Now, so
// it runs on virtual time inside a testing/synctest bubble. It does not schedule: a job
// sent to run later, snoozed or waiting to retry stays scheduled, though Drain can run it.
// Nor does it retry unless MemoryConfig.MaxAttempts is set: a failed attempt fails the job
// for good, for the jobs that wait for it too.
type Memory struct {
	lease       time.Duration
	timeLimit   time.Duration
	maxAttempts int
	perGroup    int
	rateLimit   int
	ratePeriod  time.Duration
	queues      map[string]bool
	worker      drover.WorkerConfig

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
	// turns holds, by queue, the group the last fetch took its last job from.
	turns map[string]string
	// rates holds, by queue, the starts RateLimit counts.
	rates map[string][]rateSlot
}

// rateSlot counts starts before end, as drover's queue row does.
type rateSlot struct {
	end time.Time
	n   int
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
	// MaxAttempts, if set, makes Memory retry as drover does: an attempt that fails while
	// the job has attempts left, of its own MaxAttempts or else this many, leaves it to run
	// again after the failure's RetryAfter, ready at once if that is zero. Default: a failed
	// attempt fails the job for good.
	MaxAttempts int
	// MaxRunningPerGroup, if set, is every queue's drover.QueueConfig.MaxRunningPerGroup:
	// Fetch then takes the groups in turn as a drover.Client does, and in each group the
	// jobs by priority, then run time, then the order they were sent, starting none of a
	// group already running that many. Default: no limit, and Fetch takes the queue's jobs
	// in the order they were sent.
	MaxRunningPerGroup int
	// RateLimit and RatePeriod, if set, are every queue's drover.QueueConfig.RateLimit and
	// RatePeriod: Fetch starts no more of a queue's jobs in any RatePeriod than RateLimit,
	// counting them as a drover.Client does. NewMemory panics given a RateLimit without a
	// RatePeriod. Default: no limit.
	RateLimit  int
	RatePeriod time.Duration
	// Worker configures the worker Perform and Drain run handlers on, one at a time: its
	// Concurrency is ignored. Its Hooks.Settled is called as well as theirs.
	Worker drover.WorkerConfig
}

// NewMemory returns an empty Memory.
func NewMemory(cfg MemoryConfig) *Memory {
	if cfg.Lease <= 0 {
		cfg.Lease = time.Minute
	}
	if cfg.RateLimit > 0 && cfg.RatePeriod <= 0 {
		panic("drovertest: RateLimit without a RatePeriod")
	}
	m := &Memory{
		lease: cfg.Lease, timeLimit: cfg.TimeLimit, maxAttempts: cfg.MaxAttempts,
		perGroup: cfg.MaxRunningPerGroup, worker: cfg.Worker, turns: map[string]string{},
		rateLimit: cfg.RateLimit, ratePeriod: cfg.RatePeriod, rates: map[string][]rateSlot{},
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
	return clone(j)
}

// Jobs returns copies of the queue's jobs in the given states, or in any state if none are
// given, in the order they were sent or added. An empty queue means every queue.
func (m *Memory) Jobs(queue string, states ...drover.State) []*drover.RawJob {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*drover.RawJob
	for _, id := range m.order {
		j := m.jobs[id]
		if (queue == "" || j.Queue == queue) && (len(states) == 0 || slices.Contains(states, j.State)) {
			out = append(out, clone(j))
		}
	}
	return out
}

// clone copies the job deeply enough that changing the copy leaves the original alone.
func clone(j *drover.RawJob) *drover.RawJob {
	c := *j
	c.Data, c.Progress, c.Output = bytes.Clone(j.Data), bytes.Clone(j.Progress), bytes.Clone(j.Output)
	c.Error, c.Trace = bytes.Clone(j.Error), bytes.Clone(j.Trace)
	c.DependsOn, c.Tags = slices.Clone(j.DependsOn), slices.Clone(j.Tags)
	c.Errors = slices.Clone(j.Errors)
	if j.Origin != nil {
		o := *j.Origin
		o.Errors = slices.Clone(o.Errors)
		c.Origin = &o
	}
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

// Fetch implements drover.Transport, in the order jobs were added, or with
// MaxRunningPerGroup a group at a time.
func (m *Memory) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetches++
	if err := m.exists(queue); err != nil {
		return nil, err
	}
	now := time.Now()
	limit = min(limit, m.rateRoom(queue, now))
	if limit <= 0 {
		return nil, nil
	}
	out := m.fetchUpTo(ctx, queue, limit)
	m.rated(queue, now, len(out))
	return out, nil
}

// fetchUpTo claims up to limit of the queue's ready jobs. m.mu must be held.
func (m *Memory) fetchUpTo(ctx context.Context, queue string, limit int) []*drover.RawJob {
	if m.perGroup > 0 {
		return m.fetchByGroup(ctx, queue, limit)
	}
	var out []*drover.RawJob
	for _, id := range m.order {
		if len(out) == limit {
			break
		}
		if j := m.jobs[id]; j.Queue == queue && j.State == drover.StateAvailable {
			out = append(out, m.claim(ctx, j))
		}
	}
	return out
}

// rateRoom is how many of the queue's jobs RateLimit lets start at now. m.mu must be held.
func (m *Memory) rateRoom(queue string, now time.Time) int {
	if m.rateLimit <= 0 {
		return math.MaxInt
	}
	room := m.rateLimit
	for _, s := range m.rates[queue] {
		if s.end.After(now.Add(-m.ratePeriod)) {
			room -= s.n
		}
	}
	return room
}

// rated counts n starts at now in the latest slot while it is open, or else in a new one a
// sixtieth of RatePeriod wide, and drops the slots that no longer count. m.mu must be held.
func (m *Memory) rated(queue string, now time.Time, n int) {
	if m.rateLimit <= 0 || n == 0 {
		return
	}
	slots := slices.DeleteFunc(m.rates[queue], func(s rateSlot) bool {
		return !s.end.After(now.Add(-m.ratePeriod))
	})
	if last := len(slots) - 1; last >= 0 && slots[last].end.After(now) {
		slots[last].n += n
	} else {
		slots = append(slots, rateSlot{end: now.Add(m.ratePeriod / 60), n: n})
	}
	m.rates[queue] = slots
}

// fetchByGroup claims up to limit of the queue's ready jobs, taking the groups in turn from
// where the last fetch left off, and in each its jobs in the order drover's workers take
// them until the group has MaxRunningPerGroup running. m.mu must be held.
func (m *Memory) fetchByGroup(ctx context.Context, queue string, limit int) []*drover.RawJob {
	after := m.turns[queue]
	running := map[string]int{}
	ready := map[string][]*drover.RawJob{}
	for _, id := range m.order {
		switch j := m.jobs[id]; {
		case j.Queue != queue:
		case j.State == drover.StateRunning:
			running[j.Group]++
		case j.State == drover.StateAvailable:
			ready[j.Group] = append(ready[j.Group], j)
		}
	}
	groups := slices.SortedFunc(maps.Keys(ready), func(a, b string) int { return groupturn.Compare(after, a, b) })
	var out []*drover.RawJob
	var taken []string
	for _, g := range groups {
		jobs := ready[g]
		// Stable, so that the order sent breaks ties.
		slices.SortStableFunc(jobs, func(a, b *drover.RawJob) int {
			return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.RunAt.Compare(b.RunAt))
		})
		room := limit - len(out)
		if g != "" {
			room = min(room, m.perGroup-running[g])
		}
		for _, j := range jobs[:max(0, min(room, len(jobs)))] {
			out = append(out, m.claim(ctx, j))
			taken = append(taken, g)
		}
		if len(out) == limit {
			break
		}
	}
	if len(taken) > 0 {
		m.turns[queue] = groupturn.Last(after, taken)
	}
	return out
}

// claim starts an attempt of the job and returns a copy of it. m.mu must be held.
func (m *Memory) claim(ctx context.Context, j *drover.RawJob) *drover.RawJob {
	now := time.Now()
	j.State = drover.StateRunning
	j.Attempt++
	j.AttemptedAt = now
	j.AttemptedBy = drover.WorkerID(ctx)
	j.LeaseExpiresAt = now.Add(m.lease)
	j.DeadlineAt = time.Time{}
	j.Progress = nil
	if m.timeLimit > 0 {
		j.DeadlineAt = now.Add(m.timeLimit)
		j.LeaseExpiresAt = earlier(j.LeaseExpiresAt, j.DeadlineAt)
	}
	return clone(j)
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

// Fail implements drover.Transport. Without MaxAttempts the job is left failed, and RunAt
// records when it would retry.
func (m *Memory) Fail(_ context.Context, l drover.Lease, f drover.Failure) error {
	return m.settle(l, "fail", func(j *drover.RawJob) {
		now := time.Now()
		j.State, j.Error, j.Failures, j.FinishedAt = drover.StateFailed, f.Error, j.Failures+1, now
		j.Errors = append(j.Errors, drover.AttemptError{Attempt: j.Attempt, At: now, Worker: j.AttemptedBy, Error: f.Error})
		j.RunAt = now.Add(f.RetryAfter)
		if limit := cmp.Or(j.MaxAttempts, m.maxAttempts); m.maxAttempts > 0 && j.Failures < limit {
			j.State, j.FinishedAt = readyAt(j.RunAt, now), time.Time{}
		}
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
