package drover

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shutthegoatup/drover/internal/payload"
)

// Transport is how a Worker reaches its jobs: a *droverpg.Client over Postgres, or a client of the
// HTTP lease protocol. Until v1 it may gain methods in a minor version.
type Transport interface {
	Fetch(ctx context.Context, queue string, limit int) ([]*RawJob, error)
	Extend(ctx context.Context, beats ...Heartbeat) ([]Extension, error)
	Complete(ctx context.Context, lease Lease, output json.RawMessage) error
	Fail(ctx context.Context, lease Lease, f Failure) error
	Release(ctx context.Context, lease Lease, delay time.Duration) error
	Cancel(ctx context.Context, lease Lease, reason json.RawMessage) error
}

// Supervised is a Transport whose queues need upkeep, such as taking back jobs whose leases
// ran out. A Worker runs Supervise while it works, unless WorkerConfig.NoSupervisor is set.
type Supervised interface {
	Transport
	// Supervise keeps the queues up until ctx is done. Several may run at once.
	Supervise(ctx context.Context) error
}

// Handler works one job. Returning nil completes it; an error fails the attempt, and the
// queue's retry settings decide what follows. Snooze, RetryAfter and Discard return errors
// that choose otherwise. A panic fails the attempt.
type Handler func(ctx context.Context, job *RawJob) error

// Middleware wraps every handler of a worker, outermost first. The job is settled on the
// context the handler received, without its cancellation or deadline, so what middleware puts
// on that context, such as a trace span, reaches the settle and Hooks.Settled. If a middleware
// returns without calling next, the job is settled on the context that middleware received.
type Middleware func(Handler) Handler

// WorkerConfig configures a Worker. The zero value is ready to use.
type WorkerConfig struct {
	// ID names the worker on each job it claims, as Job.AttemptedBy and AttemptError.Worker.
	// Default the host's name and the process id.
	ID string

	// Concurrency bounds how many handlers run at once across all the worker's queues, each
	// still bounded by its own Concurrency option. Queues with jobs waiting share it by
	// their Weight. A slot is held from the fetch that claims a job until the job settles;
	// a fetch that finds less than it asked for gives the rest back at once. A queue with a
	// backlog wins its share of slots freed while it fetches, which wait for it until that
	// fetch returns. Default no bound beyond each queue's own.
	Concurrency int

	// PollInterval is the wait after a fetch that found nothing, doubling with each empty
	// fetch up to PollIntervalMax, with jitter. Default 1s.
	PollInterval time.Duration

	// PollIntervalMax caps the wait between empty fetches. Default 5s.
	PollIntervalMax time.Duration

	// ShutdownTimeout is how long running handlers may finish once Run's context is done,
	// before their contexts are cancelled with cause ErrShutdown. A job that a fetch still in
	// flight delivers after then is given back without running: neither its handler nor
	// Middleware sees it, and Hooks.Settled reports it released with HandlerErr
	// ErrShutdown. Default 30s.
	ShutdownTimeout time.Duration

	// FetchTimeout bounds one fetch. Default 30s.
	FetchTimeout time.Duration

	// StuckTimeout is how long a cancelled handler may take to return before Run gives up
	// on it and reports it to OnStuck. Run then still waits for the jobs whose handlers did
	// return to be settled, within the time limits each settle has. Default 10s.
	StuckTimeout time.Duration

	// OnStuck is called for each handler that did not return after cancellation, with Run's
	// context's values.
	OnStuck func(ctx context.Context, job *RawJob)

	// Middleware wraps every handler.
	Middleware []Middleware

	// NoSupervisor stops the worker from supervising a Transport that is a Supervised.
	// Supervise it elsewhere instead.
	NoSupervisor bool

	// Hooks observe the worker, for metrics.
	Hooks WorkerHooks

	// Logger receives the worker's logs. Default slog.Default().
	Logger *slog.Logger

	// JobLogger receives what handlers log through Logger(ctx). Default Logger.
	JobLogger *slog.Logger

	// ProgressInterval is how long after a job's progress last went out, or its attempt began,
	// SetProgress sends it with a heartbeat of its own rather than with the lease's next
	// renewal. Default 5s. Negative: only with renewals.
	ProgressInterval time.Duration

	// MaxLog bounds how much of each attempt's log is kept, for a queue with
	// QueueConfig.History: what its handler logs through Logger(ctx) at Info and above.
	// Default 64 KiB. Negative: none.
	MaxLog int
}

// WorkerHooks observe what a worker does around its handlers; Middleware observes the
// handlers themselves. Any hook may be nil. They are called on the worker's own
// goroutines, several at once, so a hook must be safe for concurrent use, and one that
// blocks holds the worker up. Each gets a context carrying Run's context's values, and
// never cancelled before the hook is called.
type WorkerHooks struct {
	// Fetched is called after each fetch.
	Fetched func(context.Context, FetchInfo)

	// Heartbeat is called after each renewal, except one that shutdown cut short.
	Heartbeat func(context.Context, HeartbeatInfo)

	// Settled is called once per attempt, after its handler returned and the job was
	// settled, on the context the job was settled on: the one its handler received, values
	// from middleware included, without its cancellation or deadline. See Middleware.
	Settled func(context.Context, SettleInfo)
}

// FetchInfo describes one fetch.
type FetchInfo struct {
	Queue string
	// Jobs is how many jobs the fetch leased.
	Jobs int
	Took time.Duration
	Err  error
	// Waited is how long the queue waited for a slot of WorkerConfig.Concurrency before
	// the fetch. Long waits on a queue say the worker's other queues hold its slots.
	Waited time.Duration
}

// HeartbeatInfo describes one renewal.
type HeartbeatInfo struct {
	// Leases is how many leases the renewal carried.
	Leases int
	Took   time.Duration
	Err    error
}

// SettleInfo describes how an attempt ended.
type SettleInfo struct {
	Job     *RawJob
	Outcome Outcome
	// Ran is how long the handler ran, middleware included.
	Ran time.Duration
	// HandlerErr is what the handler returned.
	HandlerErr error
	// Err is the settle's error. With one other than ErrLeaseLost, Outcome is what the
	// worker tried to record, and the job stays leased until its lease runs out.
	Err error
}

// Outcome is how a worker ended an attempt.
type Outcome string

const (
	OutcomeCompleted Outcome = "completed"
	OutcomeFailed    Outcome = "failed"
	OutcomeReleased  Outcome = "released"
	OutcomeCancelled Outcome = "cancelled"
	// OutcomeExpired is an attempt whose lease or time limit ran out before it settled. Only
	// droverpg.Client.Attempts reports it.
	OutcomeExpired Outcome = "expired"
	// OutcomeLeaseLost is an attempt the worker did not settle, because it no longer held
	// the job.
	OutcomeLeaseLost Outcome = "lease_lost"
)

// Worker fetches jobs from its queues and runs their handlers, renewing each job's lease
// while its handler runs. Register handlers with Handle or Work, then call Run. A Worker on
// a Supervised is supervised while it works, unless WorkerConfig.NoSupervisor is set.
type Worker struct {
	t       Transport
	cfg     WorkerConfig
	queues  []*registration
	started atomic.Bool

	slots *slots

	mu      sync.Mutex
	running map[*attempt]struct{}
	// settling holds the attempts whose handlers returned, until they are settled; each
	// channel closes then.
	settling map[*attempt]chan struct{}
	wake     chan struct{}
}

type registration struct {
	queue       string
	handler     Handler
	concurrency int
	weight      int
}

// WorkOption configures one queue's registration.
type WorkOption func(*registration)

// Concurrency sets how many of the queue's jobs a worker runs at once. Default 1.
func Concurrency(n int) WorkOption {
	return func(r *registration) { r.concurrency = n }
}

// Weight sets the queue's share of WorkerConfig.Concurrency against the worker's other
// queues when they all have jobs waiting: a queue of weight 2 is given slots until it runs
// twice the jobs of one of weight 1. Default 1.
func Weight(n int) WorkOption {
	return func(r *registration) { r.weight = n }
}

// NewWorker returns a Worker that reaches its jobs through t.
func NewWorker(t Transport, cfg WorkerConfig) *Worker {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.PollIntervalMax <= 0 {
		cfg.PollIntervalMax = 5 * time.Second
	}
	cfg.PollIntervalMax = max(cfg.PollIntervalMax, cfg.PollInterval)
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.FetchTimeout <= 0 {
		cfg.FetchTimeout = 30 * time.Second
	}
	if cfg.StuckTimeout <= 0 {
		cfg.StuckTimeout = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.JobLogger == nil {
		cfg.JobLogger = cfg.Logger
	}
	if cfg.MaxLog == 0 {
		cfg.MaxLog = 64 << 10
	}
	if cfg.ProgressInterval == 0 {
		cfg.ProgressInterval = 5 * time.Second
	}
	if cfg.ID == "" {
		cfg.ID = defaultWorkerID()
	}
	return &Worker{
		t:        t,
		cfg:      cfg,
		running:  map[*attempt]struct{}{},
		settling: map[*attempt]chan struct{}{},
		wake:     make(chan struct{}, 1),
	}
}

// Handle registers h for the queue. It panics if called after Run, or twice for a queue.
func (w *Worker) Handle(queue string, h Handler, opts ...WorkOption) {
	if w.started.Load() {
		panic("drover: Handle after Run")
	}
	for _, r := range w.queues {
		if r.queue == queue {
			panic(fmt.Sprintf("drover: queue %q registered twice", queue))
		}
	}
	r := &registration{queue: queue, handler: h, concurrency: 1, weight: 1}
	for _, opt := range opts {
		opt(r)
	}
	if r.weight <= 0 {
		panic(fmt.Sprintf("drover: queue %q: weight %d", queue, r.weight))
	}
	if r.concurrency <= 0 {
		panic(fmt.Sprintf("drover: queue %q: concurrency %d", queue, r.concurrency))
	}
	w.queues = append(w.queues, r)
}

// Work registers a handler whose jobs' payloads are decoded as T. A payload that does not
// decode fails the attempt.
func Work[T any](w *Worker, queue string, h func(ctx context.Context, job *Job[T]) error, opts ...WorkOption) {
	w.Handle(queue, func(ctx context.Context, raw *RawJob) error {
		job, err := Decode[T](raw)
		if err != nil {
			return err
		}
		return h(ctx, job)
	}, opts...)
}

// Run works the registered queues until ctx is done, then stops fetching, lets running
// handlers finish for ShutdownTimeout, cancels the rest with cause ErrShutdown and gives
// their jobs back. It returns once every job it took is settled, except those whose handlers
// never returned, and returns an error only if one did not, or a settle hung past its bound.
func (w *Worker) Run(ctx context.Context) error {
	if len(w.queues) == 0 {
		return errors.New("drover: worker has no handlers")
	}
	if !w.started.CompareAndSwap(false, true) {
		return errors.New("drover: worker already run")
	}

	// Handlers and settles outlive ctx: shutdown cancels them one by one.
	base := context.WithoutCancel(ctx)
	beatCtx, stopBeats := context.WithCancel(base)
	var beats sync.WaitGroup
	beats.Go(func() { w.heartbeat(beatCtx) })

	var supervising sync.WaitGroup
	if t, ok := w.t.(Supervised); ok && !w.cfg.NoSupervisor {
		supervising.Go(func() {
			if err := t.Supervise(beatCtx); err != nil {
				w.cfg.Logger.ErrorContext(ctx, "drover: supervisor stopped", "error", err)
			}
		})
	}

	if w.cfg.Concurrency > 0 {
		w.slots = newSlots(w.cfg.Concurrency)
	}
	// Every handler's context derives from work, so that cancelling it at ShutdownTimeout
	// reaches handlers that are only starting, and those a fetch delivers later.
	work, cancelWork := context.WithCancelCause(base)
	defer cancelWork(nil)
	returned := make(chan struct{})
	defer close(returned)
	go func() {
		select {
		case <-ctx.Done():
		case <-returned:
			return
		}
		timer := time.NewTimer(w.cfg.ShutdownTimeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			cancelWork(ErrShutdown)
		case <-returned:
		}
	}()

	var handlers, fetchers sync.WaitGroup
	for _, r := range w.queues {
		fetchers.Go(func() { w.fetchLoop(ctx, base, work, r, &handlers) })
	}
	fetchers.Wait()

	err := w.drain(base, work, &handlers)
	stopBeats()
	beats.Wait()
	supervising.Wait()
	return err
}

// drain waits for running handlers after shutdown, which work's cancellation at
// ShutdownTimeout cuts short, and gives up on them StuckTimeout later. It still waits for the
// jobs whose handlers returned to be settled.
func (w *Worker) drain(ctx, work context.Context, handlers *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		handlers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-work.Done():
	}
	select {
	case <-done:
		return nil
	case <-time.After(w.cfg.StuckTimeout):
	}
	var errs []error
	stuck := w.attempts()
	for _, a := range stuck {
		w.cfg.Logger.ErrorContext(ctx, "drover: handler did not return", "queue", a.job.Queue, "job", a.job.ID)
		if w.cfg.OnStuck != nil {
			w.cfg.OnStuck(ctx, a.job)
		}
	}
	if len(stuck) > 0 {
		errs = append(errs, fmt.Errorf("drover: %d handlers did not return", len(stuck)))
	}
	if hung := w.awaitSettles(ctx, flushTimeout+settleTimeout); hung > 0 {
		errs = append(errs, fmt.Errorf("drover: %d settles did not finish", hung))
	}
	return errors.Join(errs...)
}

// awaitSettles waits up to limit for the jobs whose handlers have returned to be settled,
// each within its own bound unless a transport or Settled hook ignores it, and reports how
// many were not.
func (w *Worker) awaitSettles(ctx context.Context, limit time.Duration) int {
	w.mu.Lock()
	pending := make(map[*attempt]chan struct{}, len(w.settling))
	maps.Copy(pending, w.settling)
	w.mu.Unlock()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	for a, settled := range pending {
		select {
		case <-settled:
			delete(pending, a)
		case <-timer.C:
			hung := 0
			for a, settled := range pending {
				select {
				case <-settled:
				default:
					hung++
					w.cfg.Logger.ErrorContext(ctx, "drover: settle did not finish", "queue", a.job.Queue, "job", a.job.ID)
				}
			}
			return hung
		}
	}
	return 0
}

func (w *Worker) attempts() []*attempt {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]*attempt, 0, len(w.running))
	for a := range w.running {
		out = append(out, a)
	}
	return out
}

// fetchLoop fetches the queue's jobs while it has free slots, until stop is done.
func (w *Worker) fetchLoop(stop, base, work context.Context, r *registration, handlers *sync.WaitGroup) {
	finished := make(chan struct{}, r.concurrency)
	free, empty := r.concurrency, 0
	if w.slots != nil {
		// Slots kept for the queue's backlog go back to the others once it stops.
		defer w.slots.release(r, 0, true)
	}
	for stop.Err() == nil {
		for drained := false; !drained; {
			select {
			case <-finished:
				free++
			default:
				drained = true
			}
		}
		if free == 0 {
			select {
			case <-stop.Done():
			case <-finished:
				free++
			}
			continue
		}
		ask, waited := free, time.Duration(0)
		if w.slots != nil {
			// A queue last found empty asks for one slot, so that polling it holds back
			// little from the queues that have jobs.
			if empty > 0 {
				ask = 1
			}
			start := time.Now()
			if ask = w.slots.acquire(stop, r, ask, empty == 0); ask == 0 {
				continue
			}
			if stop.Err() != nil {
				w.slots.release(r, ask, true)
				continue
			}
			waited = time.Since(start)
		}
		// The fetch is not cancelled by stop: jobs claimed by a fetch whose answer went
		// unread would sit leased until their leases ran out.
		sent := time.Now()
		idCtx := WithWorkerID(base, w.cfg.ID)
		fetchCtx, cancel := context.WithTimeout(idCtx, w.cfg.FetchTimeout)
		jobs, err := w.t.Fetch(fetchCtx, r.queue, ask)
		cancel()
		if hook := w.cfg.Hooks.Fetched; hook != nil {
			hook(idCtx, FetchInfo{Queue: r.queue, Jobs: len(jobs), Took: time.Since(sent), Err: err, Waited: waited})
		}
		if err != nil {
			w.cfg.Logger.ErrorContext(base, "drover: fetch failed", "queue", r.queue, "error", err)
		}
		if len(jobs) > ask {
			w.cfg.Logger.ErrorContext(base, "drover: fetch returned more jobs than asked; releasing the rest",
				"queue", r.queue, "asked", ask, "got", len(jobs))
			for _, extra := range jobs[ask:] {
				if err := w.release(base, extra.Lease()); err != nil {
					w.cfg.Logger.ErrorContext(base, "drover: releasing job", "queue", r.queue, "job", extra.ID, "error", err)
				}
			}
			jobs = jobs[:ask]
		}
		if w.slots != nil {
			w.slots.release(r, ask-len(jobs), err != nil || len(jobs) < ask)
		}
		for _, job := range jobs {
			free--
			handlers.Go(func() {
				defer func() {
					if w.slots != nil {
						w.slots.release(r, 1, false)
					}
					finished <- struct{}{}
				}()
				w.work(work, r, job, sent)
			})
		}
		if err == nil && len(jobs) > 0 {
			empty = 0
			continue
		}
		wait := w.pollDelay(empty)
		empty = min(empty+1, 64)
		select {
		case <-stop.Done():
		case <-time.After(wait):
		}
	}
}

// pollDelay is the wait after the nth consecutive empty fetch: PollInterval doubled n
// times, capped at PollIntervalMax, less up to a quarter at random.
func (w *Worker) pollDelay(n int) time.Duration {
	d := w.cfg.PollInterval
	for range n {
		if d >= w.cfg.PollIntervalMax/2 {
			d = w.cfg.PollIntervalMax
			break
		}
		d *= 2
	}
	return d - rand.N(d/4+1)
}

// attempt is a job whose handler is running.
type attempt struct {
	job    *RawJob
	cancel context.CancelCauseFunc
	lease  time.Duration

	// Guarded by Worker.mu.
	// deadline is when the attempt's time limit runs out, by the worker's clock.
	deadline  time.Time
	beating   bool
	renewAt   time.Time
	expiresAt time.Time
	// expiry fires at expiresAt, so a lease that runs out is caught whatever the heartbeat
	// is waiting on. Moving expiresAt re-arms it.
	expiry   *time.Timer
	progress json.RawMessage
	// progressSent is when progress last went out with a heartbeat, or the attempt began.
	progressSent time.Time
	// pulled is set when SetProgress brings renewAt forward, so that a heartbeat already in
	// flight does not push it back.
	pulled bool
	output json.RawMessage
	log    attemptLog
}

type attemptKey struct{}

// SetProgress records the job's progress, sent with a heartbeat: at once if none has carried
// progress for WorkerConfig.ProgressInterval, otherwise with the next. ctx is the handler's.
func SetProgress(ctx context.Context, v any) error {
	return setOnAttempt(ctx, v, func(h *attemptHandle, raw json.RawMessage) {
		a := h.a
		a.progress = raw
		if every := h.w.cfg.ProgressInterval; every > 0 && a.beating && time.Since(a.progressSent) >= every {
			a.renewAt, a.pulled = time.Now(), true
			h.w.poke()
		}
	})
}

// SetOutput records the job's output, stored when it completes. ctx is the handler's.
func SetOutput(ctx context.Context, v any) error {
	return setOnAttempt(ctx, v, func(h *attemptHandle, raw json.RawMessage) { h.a.output = raw })
}

func setOnAttempt(ctx context.Context, v any, set func(*attemptHandle, json.RawMessage)) error {
	h, ok := ctx.Value(attemptKey{}).(*attemptHandle)
	if !ok {
		return errors.New("drover: not a handler's context")
	}
	raw, err := payload.Encode(v)
	if err != nil {
		return err
	}
	h.w.mu.Lock()
	defer h.w.mu.Unlock()
	set(h, raw)
	return nil
}

type attemptHandle struct {
	w   *Worker
	a   *attempt
	log *slog.Logger
}

// Logger returns the logger for the job whose handler ctx is: WorkerConfig.JobLogger, each
// line tagged with the job's id, queue and attempt and the worker's ID under "job". Log with
// the handler's ctx (InfoContext and the like) for a handler that adds trace ids to keep
// them. Outside a handler it returns slog.Default().
func Logger(ctx context.Context) *slog.Logger {
	if h, ok := ctx.Value(attemptKey{}).(*attemptHandle); ok {
		return h.log
	}
	return slog.Default()
}

// work runs the job's handler and settles the job by its result. Durations from the job
// are counted from sent, when the fetch was sent, so the worker's clock need not agree
// with the database's.
func (w *Worker) work(base context.Context, r *registration, job *RawJob, sent time.Time) {
	ctx, cancel := context.WithCancelCause(base)
	defer cancel(nil)
	var deadline time.Time
	if !job.DeadlineAt.IsZero() {
		deadline = sent.Add(job.DeadlineAt.Sub(job.AttemptedAt))
		var stop context.CancelFunc
		ctx, stop = context.WithDeadlineCause(ctx, deadline, ErrTimeLimit)
		defer stop()
	}
	lease := job.LeaseExpiresAt.Sub(job.AttemptedAt)
	a := &attempt{
		job:          job,
		cancel:       cancel,
		lease:        lease,
		deadline:     deadline,
		beating:      true,
		renewAt:      renewal(sent, lease, lease),
		expiresAt:    sent.Add(lease),
		progressSent: sent,
	}
	w.mu.Lock()
	w.running[a] = struct{}{}
	a.expiry = time.AfterFunc(time.Until(a.expiresAt), func() { w.checkExpiry(a) })
	w.mu.Unlock()
	defer a.expiry.Stop()
	w.poke()

	started := time.Now()
	handlerCtx := context.WithValue(ctx, attemptKey{}, &attemptHandle{w, a, w.jobLogger(a)})
	var seen atomic.Pointer[context.Context]
	var err error
	if cause := context.Cause(ctx); errors.Is(cause, ErrShutdown) {
		err = cause
	} else {
		err = w.call(handlerCtx, r, job, &seen)
	}
	ran := time.Since(started)
	if p := seen.Load(); p != nil {
		handlerCtx = *p
	}
	settleCtx := context.WithoutCancel(handlerCtx)

	settled := make(chan struct{})
	w.mu.Lock()
	delete(w.running, a)
	w.settling[a] = settled
	a.beating = false
	output := a.output
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		delete(w.settling, a)
		w.mu.Unlock()
		close(settled)
	}()

	cause := context.Cause(ctx)
	outcome, settleErr := OutcomeLeaseLost, error(nil)
	if errors.Is(cause, ErrLeaseLost) {
		w.cfg.Logger.WarnContext(settleCtx, "drover: lease lost; not settling", "queue", job.Queue, "job", job.ID)
	} else {
		w.flushLog(settleCtx, a)
		callCtx, cancel := context.WithTimeout(settleCtx, settleTimeout)
		outcome, settleErr = w.settle(callCtx, job.Lease(), err, cause, output)
		cancel()
		if settleErr != nil {
			w.cfg.Logger.ErrorContext(settleCtx, "drover: settling job", "queue", job.Queue, "job", job.ID, "error", settleErr)
			if errors.Is(settleErr, ErrLeaseLost) {
				outcome = OutcomeLeaseLost
			}
		}
	}
	if hook := w.cfg.Hooks.Settled; hook != nil {
		hook(settleCtx, SettleInfo{Job: job, Outcome: outcome, Ran: ran, HandlerErr: err, Err: settleErr})
	}
}

// call runs the job's handler through the middleware, recording in seen the deepest context
// passed on: the handler's, or the one given to a middleware that returned without calling
// next. Middleware may call next on another goroutine, or after call returns.
func (w *Worker) call(ctx context.Context, r *registration, job *RawJob, seen *atomic.Pointer[context.Context]) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("drover: handler panicked: %v\n%s", p, debug.Stack())
		}
	}()
	record := func(next Handler) Handler {
		return func(ctx context.Context, job *RawJob) error {
			if ctx != nil {
				seen.Store(&ctx)
			}
			return next(ctx, job)
		}
	}
	h := record(r.handler)
	for _, m := range slices.Backward(w.cfg.Middleware) {
		h = record(m(h))
	}
	return h(ctx, job)
}

// settleTimeout bounds one settle. A settle that hangs would hold its slot and, at shutdown,
// keep Run from returning; the job's lease runs out and it is tried again regardless.
const settleTimeout = 30 * time.Second

func (w *Worker) release(ctx context.Context, lease Lease) error {
	ctx, cancel := context.WithTimeout(ctx, settleTimeout)
	defer cancel()
	return w.t.Release(ctx, lease, 0)
}

func (w *Worker) settle(ctx context.Context, lease Lease, err, cause error, output json.RawMessage) (Outcome, error) {
	var (
		snooze  *SnoozeError
		discard *DiscardError
		retry   *RetryAfterError
	)
	switch {
	case err == nil:
		return OutcomeCompleted, w.t.Complete(ctx, lease, output)
	case errors.Is(cause, ErrShutdown):
		return OutcomeReleased, w.t.Release(ctx, lease, 0)
	case errors.As(err, &snooze):
		return OutcomeReleased, w.t.Release(ctx, lease, snooze.Delay)
	case errors.As(err, &discard):
		return OutcomeCancelled, w.t.Cancel(ctx, lease, ErrorJSON(cmp.Or(discard.Err, error(discard))))
	case errors.As(err, &retry):
		return OutcomeFailed, w.t.Fail(ctx, lease, Failure{Error: ErrorJSON(cmp.Or(retry.Err, error(retry))), RetryAfter: retry.Delay})
	case errors.Is(cause, ErrTimeLimit):
		return OutcomeFailed, w.t.Fail(ctx, lease, Failure{Error: ErrorJSON(cause)})
	default:
		return OutcomeFailed, w.t.Fail(ctx, lease, Failure{Error: ErrorJSON(err)})
	}
}

// checkExpiry cancels the attempt if its lease has run out unrenewed, or waits for the
// lease's renewed end.
func (w *Worker) checkExpiry(a *attempt) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !a.beating {
		return
	}
	if left := time.Until(a.expiresAt); left > 0 {
		a.expiry.Reset(left)
		return
	}
	a.expire(time.Now())
}

// expire stops renewing the attempt, whose lease ran out unrenewed, and cancels its
// handler. A lease that ends with the attempt's time limit is not lost: the deadline cancels
// the handler, which then fails the attempt. Worker.mu must be held.
func (a *attempt) expire(now time.Time) {
	a.beating = false
	if a.deadline.IsZero() || now.Before(a.deadline) {
		a.cancel(ErrLeaseLost)
	}
}

func (w *Worker) poke() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// heartbeat renews leases a third of the way through, and cancels a handler whose lease
// is lost or ran out unrenewed; checkExpiry does the latter too while a call hangs. Once any
// lease is due it renews every live one, so a worker sends one heartbeat request a round
// however its jobs' ages differ.
func (w *Worker) heartbeat(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	// After a heartbeat with log fails, the next goes without, so that a log the server
	// will not take, too big for a proxy say, cannot cost the worker its leases.
	logFailed := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		case <-timer.C:
		}
		now := time.Now()
		var (
			live   []*attempt
			beats  []Heartbeat
			due    bool
			expiry time.Time
		)
		w.mu.Lock()
		for a := range w.running {
			if !a.beating {
				continue
			}
			if !now.Before(a.expiresAt) {
				a.expire(now)
				continue
			}
			live = append(live, a)
			beats = append(beats, Heartbeat{Lease: a.job.Lease(), Progress: a.progress})
			due = due || !now.Before(a.renewAt)
			a.pulled = false
			expiry = earliest(expiry, a.expiresAt)
		}
		if due {
			for _, a := range live {
				if a.progress != nil {
					a.progressSent = now
				}
			}
		}
		chunks := make([]*logChunk, len(live))
		carried := false
		if due && !logFailed {
			budget := logPerBeat
			for i, a := range live {
				if c := a.log.chunk(budget); c != nil {
					chunks[i] = c
					beats[i].Log, beats[i].LogSeq = c.text, c.seq
					budget -= len(c.text)
					carried = true
				}
			}
		}
		w.mu.Unlock()

		if due {
			// A call outliving the first lease it carries is no use to that lease, and would
			// hold up renewing leases that start meanwhile.
			callCtx, cancel := context.WithDeadline(ctx, expiry)
			ext, err := w.t.Extend(callCtx, beats...)
			cancel()
			if err == nil && len(ext) != len(beats) {
				err = fmt.Errorf("drover: extend answered %d leases, sent %d", len(ext), len(beats))
			}
			logFailed = err != nil && carried
			if hook := w.cfg.Hooks.Heartbeat; hook != nil && (err == nil || ctx.Err() == nil) {
				hook(context.WithoutCancel(ctx), HeartbeatInfo{Leases: len(beats), Took: time.Since(now), Err: err})
			}
			w.mu.Lock()
			for i, a := range live {
				if err == nil && chunks[i] != nil {
					a.log.acked(chunks[i])
				}
				pulled := a.renewAt
				switch {
				case !a.beating:
				case err != nil:
					a.renewAt = renewal(now, a.expiresAt.Sub(now), a.lease)
				case !ext[i].Held:
					a.beating = false
					a.cancel(ErrLeaseLost)
				default:
					a.expiresAt = now.Add(ext[i].LeaseLeft)
					a.expiry.Reset(time.Until(a.expiresAt))
					if ext[i].DeadlineLeft > 0 {
						a.deadline = earliest(a.deadline, now.Add(ext[i].DeadlineLeft))
					}
					a.renewAt = renewal(now, ext[i].LeaseLeft, a.lease)
				}
				if a.pulled {
					a.renewAt = pulled
				}
			}
			w.mu.Unlock()
			if err != nil && ctx.Err() == nil {
				w.cfg.Logger.ErrorContext(ctx, "drover: heartbeat failed", "leases", len(beats), "error", err)
			}
		}

		var next time.Time
		w.mu.Lock()
		for a := range w.running {
			if a.beating {
				next = earliest(next, a.renewAt)
			}
		}
		w.mu.Unlock()
		if !next.IsZero() {
			timer.Reset(time.Until(next))
		}
	}
}

// earliest returns the earlier of a and b, ignoring a zero time.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

// renewal is when to renew a lease with left to run: a third of the way, but no sooner
// than a tenth of a full lease, so that a lease cut short by a deadline or by failed
// renewals is not renewed ever more often. Never after it runs out.
func renewal(now time.Time, left, lease time.Duration) time.Time {
	return now.Add(min(left, max(left/3, lease/10)))
}

// SnoozeError is the error Snooze returns.
type SnoozeError struct {
	// Delay is how long the job waits before it is ready again.
	Delay time.Duration
}

func (e *SnoozeError) Error() string { return fmt.Sprintf("drover: snooze for %v", e.Delay) }

// Snooze, returned by a handler, gives the job back to run again after delay. The attempt
// does not count against the job's retries.
func Snooze(delay time.Duration) error { return &SnoozeError{Delay: delay} }

// DiscardError is the error Discard returns.
type DiscardError struct {
	// Err is why the job was discarded, recorded as its error. It may be nil.
	Err error
}

func (e *DiscardError) Error() string {
	if e.Err == nil {
		return "drover: discard"
	}
	return "drover: discard: " + e.Err.Error()
}

func (e *DiscardError) Unwrap() error { return e.Err }

// Discard, returned by a handler, cancels the job for good, recording err as its error.
func Discard(err error) error { return &DiscardError{Err: err} }

// RetryAfterError is the error RetryAfter returns.
type RetryAfterError struct {
	// Delay replaces the queue's retry delay for this failure.
	Delay time.Duration
	// Err is why the attempt failed, recorded as the job's error. It may be nil.
	Err error
}

func (e *RetryAfterError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("drover: retry after %v", e.Delay)
	}
	return e.Err.Error()
}

func (e *RetryAfterError) Unwrap() error { return e.Err }

// RetryAfter, returned by a handler, fails the attempt with err and retries after delay
// instead of the queue's backoff.
func RetryAfter(delay time.Duration, err error) error {
	return &RetryAfterError{Delay: delay, Err: err}
}
