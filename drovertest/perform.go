package drovertest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/shutthegoatup/drover"
)

// Performed is how one attempt that Perform or Drain ran ended.
type Performed struct {
	// Job is a copy of the job as the attempt's settle left it.
	Job     *drover.RawJob
	Outcome drover.Outcome
	// Output is what the handler set with drover.SetOutput, as stored when the job
	// completed; nil otherwise.
	Output json.RawMessage
	// Err is what the handler returned.
	Err error
}

// Perform sends data to the queue as Send does, then runs h once on that job, on a
// drover.Worker on m configured by MemoryConfig.Worker, and reports how the worker settled
// it. h gets an attempt's context, so drover.Logger, SetProgress and SetOutput work, and
// what it returns settles the job as it would on Postgres: Snooze releases it, Discard
// cancels it, and an error fails the attempt. The job runs at once even if sent to run
// later; one sent to wait for other jobs, or that is a duplicate, is refused. Jobs h sends
// to m are queued, not run.
//
// The error is the send's, or ctx's if it ends first; the handler's is in Performed.Err.
func Perform[T any](ctx context.Context, m *Memory, queue string, h func(context.Context, *drover.Job[T]) error, data any, opts ...drover.SendOption) (Performed, error) {
	sent, err := m.Send(ctx, queue, data, opts...)
	if err != nil {
		return Performed{}, err
	}
	if sent.Duplicate {
		return Performed{}, fmt.Errorf("%w: Perform's job is a duplicate of job %q", drover.ErrDuplicate, sent.ID)
	}
	if s := m.Job(sent.ID).State; s != drover.StateAvailable && s != drover.StateScheduled {
		return Performed{}, fmt.Errorf("%w: Perform's job %s is %s", drover.ErrJobState, sent.ID, s)
	}
	fetched := false
	next := func(ctx context.Context) *drover.RawJob {
		m.mu.Lock()
		defer m.mu.Unlock()
		j := m.jobs[sent.ID]
		if fetched || j.State != drover.StateAvailable && j.State != drover.StateScheduled {
			return nil
		}
		fetched = true
		return m.claim(ctx, j)
	}
	ran, err := run(ctx, m, queue, h, next, true)
	if err != nil {
		return Performed{}, err
	}
	if len(ran) == 0 {
		return Performed{}, fmt.Errorf("drovertest: job %s changed before Perform ran it", sent.ID)
	}
	return ran[0], nil
}

// DrainConfig configures Drain. The zero value is ready to use.
type DrainConfig struct {
	// Scheduled also runs the queue's scheduled jobs, as though their time had come: those
	// sent to run later, snoozed, or waiting to retry. Default: they stay scheduled.
	Scheduled bool
	// Limit bounds the attempts Drain runs, so that a job that keeps coming back cannot
	// run forever. Default 1000.
	Limit int
}

// Drained is what Drain ran.
type Drained struct {
	// Completed, Failed, Released and Cancelled count the attempts that ended each way.
	Completed, Failed, Released, Cancelled int
	// Attempts lists every attempt, in the order they ran.
	Attempts []Performed
}

// Drain runs h on the queue's ready jobs, one at a time, until it has none, as Perform runs
// one, and reports what it ran. Jobs become ready as they would while it runs, and it runs
// them too: those h sends, those released when the jobs they wait for finish, those
// snoozed for no time and, with MemoryConfig.MaxAttempts, those retried at once. It takes
// them in the order drover's workers do: higher priority first, then earlier run time, then
// the order they were sent.
//
// It returns an error if the queue does not exist, if ctx ends first, or if it ran Limit
// attempts and the queue still has jobs to run; Drained then reports what it did run.
func Drain[T any](ctx context.Context, m *Memory, queue string, h func(context.Context, *drover.Job[T]) error, cfg DrainConfig) (Drained, error) {
	if cfg.Limit <= 0 {
		cfg.Limit = 1000
	}
	m.mu.Lock()
	err := m.exists(queue)
	m.mu.Unlock()
	if err != nil {
		return Drained{}, err
	}
	claimed, over := 0, false
	next := func(ctx context.Context) *drover.RawJob {
		m.mu.Lock()
		defer m.mu.Unlock()
		j := m.nextReady(queue, cfg.Scheduled)
		if j == nil {
			return nil
		}
		if claimed == cfg.Limit {
			over = true
			return nil
		}
		claimed++
		return m.claim(ctx, j)
	}
	ran, err := run(ctx, m, queue, h, next, false)
	d := Drained{Attempts: ran}
	for _, p := range ran {
		switch p.Outcome {
		case drover.OutcomeCompleted:
			d.Completed++
		case drover.OutcomeFailed:
			d.Failed++
		case drover.OutcomeReleased:
			d.Released++
		case drover.OutcomeCancelled:
			d.Cancelled++
		}
	}
	if err == nil && over {
		err = fmt.Errorf("drovertest: drained %d attempts, the limit, and %q still has jobs to run", cfg.Limit, queue)
	}
	return d, err
}

// nextReady returns the queue's job that a worker would take next, counting scheduled ones
// as ready if asked to, or nil. m.mu must be held.
func (m *Memory) nextReady(queue string, scheduled bool) *drover.RawJob {
	var best *drover.RawJob
	for _, id := range m.order {
		j := m.jobs[id]
		if j.Queue != queue || j.State != drover.StateAvailable && (!scheduled || j.State != drover.StateScheduled) {
			continue
		}
		// m.order is the send order, so a tie keeps the earlier job.
		if best == nil || j.Priority > best.Priority || j.Priority == best.Priority && j.RunAt.Before(best.RunAt) {
			best = j
		}
	}
	return best
}

// transport is m, but fetching the job next picks, one at a time.
type transport struct {
	*Memory
	next func(ctx context.Context) *drover.RawJob
	// empty is called when next finds none.
	empty func()
}

func (t transport) Fetch(ctx context.Context, _ string, _ int) ([]*drover.RawJob, error) {
	if j := t.next(ctx); j != nil {
		return []*drover.RawJob{j}, nil
	}
	t.empty()
	return nil, nil
}

// run works the queue's jobs that next picks on a worker on m until next finds none, or
// after the first settle if once is set, and returns each attempt in the order they ran.
func run[T any](ctx context.Context, m *Memory, queue string, h func(context.Context, *drover.Job[T]) error, next func(context.Context) *drover.RawJob, once bool) ([]Performed, error) {
	stop := make(chan struct{})
	var halt sync.Once
	done := func() { halt.Do(func() { close(stop) }) }

	var mu sync.Mutex
	var ran []Performed
	cfg := m.worker
	cfg.Concurrency = 0
	cfg.Hooks.Settled = func(ctx context.Context, info drover.SettleInfo) {
		if hook := m.worker.Hooks.Settled; hook != nil {
			hook(ctx, info)
		}
		p := Performed{Job: m.Job(info.Job.ID), Outcome: info.Outcome, Err: info.HandlerErr}
		if p.Job != nil && p.Outcome == drover.OutcomeCompleted {
			p.Output = bytes.Clone(p.Job.Output)
		}
		mu.Lock()
		ran = append(ran, p)
		mu.Unlock()
		if once {
			done()
		}
	}
	w := drover.NewWorker(transport{Memory: m, next: next, empty: done}, cfg)
	drover.Work(w, queue, h)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- w.Run(runCtx) }()
	var err error
	select {
	case <-stop:
	case <-ctx.Done():
		err = context.Cause(ctx)
	}
	cancel()
	err = cmp.Or(<-stopped, err)
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(ran), err
}
