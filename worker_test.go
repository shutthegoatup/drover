package drover_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

// runWorker runs w until stop is called, which waits for Run to return and gives its error.
func runWorker(t *testing.T, w *drover.Worker) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	return func() error {
		cancel()
		return <-done
	}
}

func quietConfig() drover.WorkerConfig {
	return drover.WorkerConfig{Logger: discardLogger()}
}

func TestWorkerCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		type photo struct{ ID int }
		var ids []uuid.UUID
		for i := range 4 {
			ids = append(ids, m.Add("photos", photo{i}))
		}
		var running, peak atomic.Int32
		release := make(chan struct{})
		w := drover.NewWorker(m, quietConfig())
		drover.Work(w, "photos", func(ctx context.Context, j *drover.Job[photo]) error {
			n := running.Add(1)
			defer running.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			<-release
			return drover.SetOutput(ctx, map[string]int{"done": j.Data.ID})
		}, drover.Concurrency(2))
		stop := runWorker(t, w)
		synctest.Wait()
		if got := running.Load(); got != 2 {
			t.Fatalf("%d handlers running, want 2", got)
		}
		close(release)
		time.Sleep(10 * time.Second)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if peak.Load() != 2 {
			t.Errorf("peak concurrency %d, want 2", peak.Load())
		}
		for i, id := range ids {
			j := m.Job(id)
			want := fmt.Sprintf(`{"done":%d}`, i)
			if j.State != drover.StateCompleted || string(j.Output) != want {
				t.Errorf("job %d: %s with output %s, want completed with %s", i, j.State, j.Output, want)
			}
		}
	})
}

func TestJobLoggerTagsEachLine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		id := m.Add("q", 1)
		var buf strings.Builder
		cfg := quietConfig()
		cfg.ID = "w1"
		cfg.JobLogger = slog.New(slog.NewJSONHandler(&buf, nil))
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			drover.Logger(ctx).InfoContext(ctx, "working", "n", 1)
			return nil
		})
		stop := runWorker(t, w)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		var line struct {
			Msg string
			N   int
			Job struct {
				ID, Queue, Worker string
				Attempt           int
			}
		}
		if err := json.Unmarshal([]byte(buf.String()), &line); err != nil {
			t.Fatalf("logged %q: %v", buf.String(), err)
		}
		if line.Msg != "working" || line.N != 1 || line.Job.ID != id.String() || line.Job.Queue != "q" || line.Job.Attempt != 1 || line.Job.Worker != "w1" {
			t.Fatalf("logged %+v, want the line tagged with its job", line)
		}
	})
	if drover.Logger(context.Background()) != slog.Default() {
		t.Error("outside a handler, Logger is not slog.Default()")
	}
}

// refusesLogs is a server whose jobs keep history but which refuses any heartbeat that
// carries log, as a proxy with a small body limit might.
type refusesLogs struct {
	*drovertest.Memory
	refused atomic.Int32
}

func (r *refusesLogs) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	jobs, err := r.Memory.Fetch(ctx, queue, limit)
	for _, j := range jobs {
		j.History = true
	}
	return jobs, err
}

func (r *refusesLogs) Extend(ctx context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	for _, hb := range beats {
		if hb.Log != "" {
			r.refused.Add(1)
			return nil, errors.New("413 too large")
		}
	}
	return r.Memory.Extend(ctx, beats...)
}

func TestRefusedLogCostsNoLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &refusesLogs{Memory: drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})}
		logged, plain := m.Add("logged", 1), m.Add("plain", 2)
		w := drover.NewWorker(m, quietConfig())
		for _, q := range []string{"logged", "plain"} {
			w.Handle(q, func(ctx context.Context, j *drover.RawJob) error {
				drover.Logger(ctx).InfoContext(ctx, "working")
				time.Sleep(2 * time.Minute)
				return nil
			})
		}
		stop := runWorker(t, w)
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if m.refused.Load() == 0 {
			t.Fatal("no heartbeat carried the log")
		}
		for _, id := range []uuid.UUID{logged, plain} {
			if j := m.Job(id); j.State != drover.StateCompleted {
				t.Errorf("job %s is %s, want completed", id, j.State)
			}
		}
	})
}

func TestWorkerConcurrencyIsSharedFairly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: time.Minute})
		for i := range 10 {
			m.Add("busy", i)
		}
		cfg := quietConfig()
		cfg.Concurrency = 2
		w := drover.NewWorker(m, cfg)
		var running, peak atomic.Int32
		quietStarted := make(chan time.Time, 1)
		handler := func(ctx context.Context, j *drover.RawJob) error {
			n := running.Add(1)
			defer running.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			if j.Queue == "quiet" {
				quietStarted <- time.Now()
			}
			time.Sleep(10 * time.Second)
			return nil
		}
		w.Handle("busy", handler, drover.Concurrency(10))
		w.Handle("quiet", handler, drover.Concurrency(2))
		start := time.Now()
		stop := runWorker(t, w)
		time.Sleep(time.Second)
		m.Add("quiet", 0)

		// Busy holds both slots with eight jobs still waiting, and could take more; quiet
		// takes the first slot freed, rather than waiting behind them all.
		at := <-quietStarted
		if waited := at.Sub(start); waited > 11*time.Second {
			t.Errorf("the quiet queue's job started after %v, behind the busy queue's backlog", waited)
		}
		time.Sleep(2 * time.Minute)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if peak.Load() != 2 {
			t.Errorf("peak %d handlers, want the worker's 2", peak.Load())
		}
	})
}

func TestWorkerHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})
		a, b := m.Add("q", 1), m.Add("q", 2)
		release := make(chan struct{})
		w := drover.NewWorker(m, quietConfig())
		w.Handle("q", func(ctx context.Context, j *drover.RawJob) error {
			if err := drover.SetProgress(ctx, map[string]string{"job": j.ID.String()}); err != nil {
				return err
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}, drover.Concurrency(2))
		stop := runWorker(t, w)
		time.Sleep(65 * time.Second)
		close(release)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		extends := m.Extends()
		// Renewed every 10s, a third of the lease: at 10, 20, ..., 60.
		if len(extends) != 6 {
			t.Fatalf("%d heartbeat calls in 65s, want 6", len(extends))
		}
		for i, beats := range extends {
			if len(beats) != 2 {
				t.Errorf("heartbeat %d carried %d leases, want both", i, len(beats))
			}
			for _, hb := range beats {
				if !strings.Contains(string(hb.Progress), hb.Lease.ID.String()) {
					t.Errorf("heartbeat %d: progress %s does not name its job", i, hb.Progress)
				}
			}
		}
		for _, id := range []uuid.UUID{a, b} {
			if j := m.Job(id); j.State != drover.StateCompleted {
				t.Errorf("job %s is %s, want completed", id, j.State)
			}
		}
	})
}

func TestWorkerLostLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})
		id := m.Add("q", 1)
		cause := make(chan error, 1)
		w := drover.NewWorker(m, quietConfig())
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			cause <- context.Cause(ctx)
			return ctx.Err()
		})
		stop := runWorker(t, w)
		synctest.Wait()
		m.LoseLease(id)
		time.Sleep(10 * time.Second)
		if err := <-cause; !errors.Is(err, drover.ErrLeaseLost) {
			t.Fatalf("handler's cause = %v, want ErrLeaseLost", err)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if n := m.Settles(); n != 0 {
			t.Fatalf("the worker tried %d settles of a lost job", n)
		}
	})
}

// hangingExtends is a transport whose heartbeats never answer.
type hangingExtends struct{ *drovertest.Memory }

func (hangingExtends) Extend(ctx context.Context, _ ...drover.Heartbeat) ([]drover.Extension, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A heartbeat that hangs must not keep a handler running past its lease.
func TestWorkerHungHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})
		m.Add("q", 1)
		lost := make(chan time.Duration, 1)
		start := time.Now()
		w := drover.NewWorker(hangingExtends{m}, quietConfig())
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			if errors.Is(context.Cause(ctx), drover.ErrLeaseLost) {
				lost <- time.Since(start)
			}
			return ctx.Err()
		})
		stop := runWorker(t, w)
		if got := <-lost; got != 30*time.Second {
			t.Errorf("handler cancelled after %v, want 30s", got)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
	})
}

// twoLeases serves queue "short" from its own Memory, so that one worker holds leases of
// different lengths, and its heartbeats never answer.
type twoLeases struct {
	hangingExtends
	short *drovertest.Memory
}

func (x twoLeases) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	if queue == "short" {
		return x.short.Fetch(ctx, queue, limit)
	}
	return x.hangingExtends.Fetch(ctx, queue, limit)
}

// A heartbeat stuck renewing one lease must not keep a job fetched meanwhile running past
// its own, shorter lease.
func TestWorkerHungHeartbeatCancelsLaterShorterLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		long := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 10 * time.Minute})
		short := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})
		long.Add("long", 1)
		w := drover.NewWorker(twoLeases{hangingExtends{long}, short}, quietConfig())
		w.Handle("long", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			return ctx.Err()
		})
		type ran struct {
			took  time.Duration
			cause error
		}
		shortRan := make(chan ran, 1)
		w.Handle("short", func(ctx context.Context, _ *drover.RawJob) error {
			start := time.Now()
			<-ctx.Done()
			shortRan <- ran{time.Since(start), context.Cause(ctx)}
			return ctx.Err()
		})
		stop := runWorker(t, w)
		// The long lease's first renewal, a third of the way through, never answers.
		time.Sleep(4 * time.Minute)
		short.Add("short", 1)
		got := <-shortRan
		if !errors.Is(got.cause, drover.ErrLeaseLost) || got.took > 30*time.Second {
			t.Errorf("short job cancelled after %v with %v, want ErrLeaseLost within its 30s lease", got.took, got.cause)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
	})
}

// shrinkingLease renews once with a lease much shorter than the one the job was fetched
// with, as after its queue is declared again with a shorter Lease, and never answers again.
type shrinkingLease struct {
	*drovertest.Memory
	calls atomic.Int32
}

func (s *shrinkingLease) Extend(ctx context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	if s.calls.Add(1) > 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ext := make([]drover.Extension, len(beats))
	for i := range ext {
		ext[i] = drover.Extension{Held: true, LeaseLeft: 30 * time.Second}
	}
	return ext, nil
}

// A lease a renewal shortened runs out at its new end.
func TestWorkerShortenedLeaseRunsOutOnTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &shrinkingLease{Memory: drovertest.NewMemory(drovertest.MemoryConfig{Lease: 10 * time.Minute})}
		m.Add("q", 1)
		cancelled := make(chan time.Duration, 1)
		start := time.Now()
		w := drover.NewWorker(m, quietConfig())
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			if errors.Is(context.Cause(ctx), drover.ErrLeaseLost) {
				cancelled <- time.Since(start)
			}
			return ctx.Err()
		})
		stop := runWorker(t, w)
		// Renewed at a third of 10m to a 30s lease, it runs out 30s later.
		want := 10*time.Minute/3 + 30*time.Second
		if got := <-cancelled; got > want {
			t.Errorf("handler cancelled after %v, want by %v", got, want)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
	})
}

// Jobs fetched at different times share one heartbeat call.
func TestWorkerRenewsAllLeasesTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})
		m.Add("q", 1)
		release := make(chan struct{})
		w := drover.NewWorker(m, quietConfig())
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}, drover.Concurrency(2))
		stop := runWorker(t, w)
		time.Sleep(4 * time.Second)
		m.Add("q", 2)
		time.Sleep(21 * time.Second)
		close(release)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		for i, beats := range m.Extends() {
			if len(beats) != 2 {
				t.Errorf("heartbeat %d carried %d leases, want both", i, len(beats))
			}
		}
		if len(m.Extends()) == 0 {
			t.Fatal("no heartbeats")
		}
	})
}

// With every heartbeat failing, the worker gives the job up when its lease runs out.
func TestWorkerWatchdog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second})
		m.Add("q", 1)
		m.FailExtends(errors.New("network down"))
		lostAt := make(chan time.Duration, 1)
		w := drover.NewWorker(m, quietConfig())
		start := time.Now()
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			lostAt <- time.Since(start)
			return ctx.Err()
		})
		stop := runWorker(t, w)
		if got := <-lostAt; got != 30*time.Second {
			t.Errorf("handler cancelled after %v, want 30s", got)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWorkerOutcomes(t *testing.T) {
	tests := []struct {
		name    string
		handler drover.Handler
		state   drover.State
		error   string
		runIn   time.Duration
	}{
		{"error fails", func(context.Context, *drover.RawJob) error { return errors.New("boom") },
			drover.StateFailed, `{"message":"boom"}`, 0},
		{"panic fails", func(context.Context, *drover.RawJob) error { panic("oops") },
			drover.StateFailed, "drover: handler panicked: oops", 0},
		{"retry after", func(context.Context, *drover.RawJob) error {
			return drover.RetryAfter(time.Hour, errors.New("rate limited"))
		}, drover.StateFailed, `{"message":"rate limited"}`, time.Hour},
		{"discard cancels", func(context.Context, *drover.RawJob) error { return drover.Discard(errors.New("bad input")) },
			drover.StateCancelled, `{"message":"bad input"}`, 0},
		{"snooze releases", func(context.Context, *drover.RawJob) error { return drover.Snooze(time.Minute) },
			drover.StateScheduled, "", time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := drovertest.NewMemory(drovertest.MemoryConfig{})
				id := m.Add("q", 1)
				w := drover.NewWorker(m, quietConfig())
				w.Handle("q", tt.handler)
				stop := runWorker(t, w)
				synctest.Wait()
				start := time.Now()
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				j := m.Job(id)
				if j.State != tt.state || !strings.Contains(string(j.Error), tt.error) {
					t.Fatalf("job is %s with error %s; want %s with %s", j.State, j.Error, tt.state, tt.error)
				}
				if got := j.RunAt.Sub(start); tt.runIn > 0 && got != tt.runIn {
					t.Errorf("runs again in %v, want %v", got, tt.runIn)
				}
			})
		})
	}
}

// Middleware can tell how a handler chose to end its job, through any wrapping.
func TestHandlerOutcomeErrorsAreRecognisable(t *testing.T) {
	reason := errors.New("bad input")
	tests := []struct {
		name  string
		err   error
		state drover.State
		check func(error) bool
	}{
		{"snooze", drover.Snooze(time.Minute), drover.StateScheduled, func(err error) bool {
			snooze, ok := errors.AsType[*drover.SnoozeError](err)
			return ok && snooze.Delay == time.Minute
		}},
		{"discard", drover.Discard(reason), drover.StateCancelled, func(err error) bool {
			discard, ok := errors.AsType[*drover.DiscardError](err)
			return ok && errors.Is(discard.Err, reason)
		}},
		{"retry after", drover.RetryAfter(time.Hour, reason), drover.StateFailed, func(err error) bool {
			retry, ok := errors.AsType[*drover.RetryAfterError](err)
			return ok && retry.Delay == time.Hour && errors.Is(retry.Err, reason)
		}},
		// A reason left nil must not stop the job being settled.
		{"discard without a reason", &drover.DiscardError{}, drover.StateCancelled, func(err error) bool {
			_, ok := errors.AsType[*drover.DiscardError](err)
			return ok
		}},
		{"retry after without a reason", drover.RetryAfter(time.Hour, nil), drover.StateFailed, func(err error) bool {
			_, ok := errors.AsType[*drover.RetryAfterError](err)
			return ok
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := drovertest.NewMemory(drovertest.MemoryConfig{})
				id := m.Add("q", 1)
				var seen error
				cfg := quietConfig()
				cfg.Middleware = []drover.Middleware{func(next drover.Handler) drover.Handler {
					return func(ctx context.Context, j *drover.RawJob) error {
						seen = next(ctx, j)
						return seen
					}
				}}
				w := drover.NewWorker(m, cfg)
				w.Handle("q", func(context.Context, *drover.RawJob) error {
					return fmt.Errorf("handling: %w", tt.err)
				})
				stop := runWorker(t, w)
				synctest.Wait()
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if !tt.check(seen) {
					t.Errorf("middleware could not recognise %v", seen)
				}
				if j := m.Job(id); j.State != tt.state {
					t.Errorf("job is %s, want %s", j.State, tt.state)
				}
			})
		})
	}
}

func TestWorkerUndecodablePayloadFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		id := m.Add("q", "not a number")
		w := drover.NewWorker(m, quietConfig())
		drover.Work(w, "q", func(context.Context, *drover.Job[int]) error { return nil })
		stop := runWorker(t, w)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if j := m.Job(id); j.State != drover.StateFailed || !strings.Contains(string(j.Error), "decoding data") {
			t.Fatalf("job = %s, %s", j.State, j.Error)
		}
	})
}

func TestWorkerTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second, TimeLimit: 45 * time.Second})
		id := m.Add("q", 1)
		ended := make(chan time.Duration, 1)
		start := time.Now()
		w := drover.NewWorker(m, quietConfig())
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			ended <- time.Since(start)
			return ctx.Err()
		})
		stop := runWorker(t, w)
		if got := <-ended; got != 45*time.Second {
			t.Errorf("handler cancelled after %v, want 45s", got)
		}
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if j := m.Job(id); j.State != drover.StateFailed || !strings.Contains(string(j.Error), "time limit") {
			t.Fatalf("job = %s, %s", j.State, j.Error)
		}
	})
}

func TestWorkerShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		quick, slow := m.Add("q", "quick"), m.Add("q", "slow")
		var causes sync.Map
		cfg := quietConfig()
		cfg.ShutdownTimeout = 20 * time.Second
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(ctx context.Context, j *drover.RawJob) error {
			d := 10 * time.Second
			if string(j.Data) == `"slow"` {
				d = time.Hour
			}
			select {
			case <-time.After(d):
				return nil
			case <-ctx.Done():
				causes.Store(j.ID, context.Cause(ctx))
				return ctx.Err()
			}
		}, drover.Concurrency(2))
		stop := runWorker(t, w)
		synctest.Wait()
		fetches := m.Fetches()
		start := time.Now()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took != 20*time.Second {
			t.Errorf("shutdown took %v, want the 20s timeout", took)
		}
		if m.Fetches() != fetches {
			t.Error("fetched after shutdown began")
		}
		if j := m.Job(quick); j.State != drover.StateCompleted {
			t.Errorf("quick job = %s, want completed within the timeout", j.State)
		}
		if c, _ := causes.Load(slow); c == nil || !errors.Is(c.(error), drover.ErrShutdown) {
			t.Errorf("slow job's cause = %v, want ErrShutdown", c)
		}
		if j := m.Job(slow); j.State != drover.StateAvailable {
			t.Errorf("slow job = %s, want released", j.State)
		}
	})
}

func TestWorkerStuckHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		id := m.Add("q", 1)
		unblock := make(chan struct{})
		var stuck []uuid.UUID
		cfg := quietConfig()
		cfg.ShutdownTimeout, cfg.StuckTimeout = time.Second, time.Second
		cfg.OnStuck = func(_ context.Context, j *drover.RawJob) { stuck = append(stuck, j.ID) }
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(context.Context, *drover.RawJob) error {
			<-unblock
			return nil
		})
		stop := runWorker(t, w)
		synctest.Wait()
		if err := stop(); err == nil {
			t.Error("Run returned nil with a handler stuck")
		}
		if len(stuck) != 1 || stuck[0] != id {
			t.Errorf("OnStuck saw %v, want %s", stuck, id)
		}
		close(unblock)
	})
}

func TestWorkerMiddleware(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		m.Add("q", 1)
		var order []string
		mark := func(name string) drover.Middleware {
			return func(next drover.Handler) drover.Handler {
				return func(ctx context.Context, j *drover.RawJob) error {
					order = append(order, name)
					return next(ctx, j)
				}
			}
		}
		cfg := quietConfig()
		cfg.Middleware = []drover.Middleware{mark("outer"), mark("inner")}
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(context.Context, *drover.RawJob) error {
			order = append(order, "handler")
			return nil
		})
		stop := runWorker(t, w)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(order, ","); got != "outer,inner,handler" {
			t.Fatalf("order = %s", got)
		}
	})
}

func TestWorkerHooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{Lease: time.Minute})
		done, snoozed, lost := m.Add("q", "done"), m.Add("q", "snooze"), m.Add("q", "lost")
		var (
			mu       sync.Mutex
			fetched  int
			beats    int
			outcomes = map[uuid.UUID]drover.Outcome{}
		)
		// Every hook gets Run's context's values, not cancelled even when shutdown is.
		hookCtx := func(name string, ctx context.Context) {
			if ctx.Value(ctxKey{}) != "run" || ctx.Err() != nil {
				t.Errorf("%s context: value %v, err %v", name, ctx.Value(ctxKey{}), ctx.Err())
			}
		}
		cfg := quietConfig()
		cfg.Hooks = drover.WorkerHooks{
			Fetched: func(ctx context.Context, f drover.FetchInfo) {
				mu.Lock()
				defer mu.Unlock()
				hookCtx("Fetched", ctx)
				if drover.WorkerID(ctx) == "" {
					t.Error("Fetched context has no worker ID")
				}
				if f.Queue != "q" || f.Err != nil {
					t.Errorf("Fetched(%q, err %v)", f.Queue, f.Err)
				}
				fetched += f.Jobs
			},
			Heartbeat: func(ctx context.Context, h drover.HeartbeatInfo) {
				mu.Lock()
				defer mu.Unlock()
				hookCtx("Heartbeat", ctx)
				if h.Err != nil {
					t.Errorf("Heartbeat: %v", h.Err)
				}
				beats += h.Leases
			},
			Settled: func(ctx context.Context, s drover.SettleInfo) {
				mu.Lock()
				defer mu.Unlock()
				hookCtx("Settled", ctx)
				if s.Err != nil {
					t.Errorf("Settled(%s): %v", s.Job.ID, s.Err)
				}
				if snoozing := s.HandlerErr != nil; snoozing != (s.Job.ID == snoozed) {
					t.Errorf("Settled(%s): handler error %v", s.Job.ID, s.HandlerErr)
				}
				outcomes[s.Job.ID] = s.Outcome
			},
		}
		w := drover.NewWorker(m, cfg)
		drover.Work(w, "q", func(ctx context.Context, j *drover.Job[string]) error {
			switch j.Data {
			case "snooze":
				return drover.Snooze(time.Hour)
			case "lost":
				<-ctx.Done()
			}
			return nil
		}, drover.Concurrency(3))
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), ctxKey{}, "run"))
		ran := make(chan error, 1)
		go func() { ran <- w.Run(ctx) }()
		stop := func() error { cancel(); return <-ran }
		time.Sleep(30 * time.Second)
		synctest.Wait()
		m.LoseLease(lost)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if fetched != 3 {
			t.Errorf("Fetched counted %d jobs, want 3", fetched)
		}
		if beats != 2 {
			t.Errorf("Heartbeat counted %d leases, want 2: one renewal, then the lost one", beats)
		}
		want := map[uuid.UUID]drover.Outcome{
			done: drover.OutcomeCompleted, snoozed: drover.OutcomeReleased, lost: drover.OutcomeLeaseLost,
		}
		if !maps.Equal(outcomes, want) {
			t.Errorf("outcomes = %v, want %v", outcomes, want)
		}
	})
}

func TestWorkerHooksSettleLosesLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := drovertest.NewMemory(drovertest.MemoryConfig{})
		id := m.Add("q", 1)
		var (
			outcome drover.Outcome
			settled error
		)
		cfg := quietConfig()
		cfg.Hooks.Settled = func(_ context.Context, s drover.SettleInfo) { outcome, settled = s.Outcome, s.Err }
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(context.Context, *drover.RawJob) error {
			m.LoseLease(id)
			return nil
		})
		stop := runWorker(t, w)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if outcome != drover.OutcomeLeaseLost || !errors.Is(settled, drover.ErrLeaseLost) {
			t.Fatalf("Settled(%s, %v), want lease_lost with ErrLeaseLost", outcome, settled)
		}
	})
}

func TestSetProgressOutsideHandler(t *testing.T) {
	if err := drover.SetProgress(context.Background(), 1); err == nil {
		t.Fatal("SetProgress outside a handler succeeded")
	}
}

func TestWorkerRejectsBadSetup(t *testing.T) {
	w := drover.NewWorker(drovertest.NewMemory(drovertest.MemoryConfig{}), quietConfig())
	if err := w.Run(t.Context()); err == nil {
		t.Error("Run with no handlers succeeded")
	}
	w.Handle("q", func(context.Context, *drover.RawJob) error { return nil })
	defer func() {
		if recover() == nil {
			t.Error("registering a queue twice did not panic")
		}
	}()
	w.Handle("q", func(context.Context, *drover.RawJob) error { return nil })
}

func TestWorkerRunsOnce(t *testing.T) {
	w := drover.NewWorker(drovertest.NewMemory(drovertest.MemoryConfig{}), quietConfig())
	w.Handle("q", func(context.Context, *drover.RawJob) error { return nil })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- w.Run(ctx) }()
	}
	if err1, err2 := <-errs, <-errs; (err1 == nil) == (err2 == nil) {
		t.Fatalf("two Runs returned %v and %v, want exactly one error", err1, err2)
	}
}

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// timedExtends records when each heartbeat call was made, and what progress it carried.
type timedExtends struct {
	*drovertest.Memory
	start time.Time
	mu    sync.Mutex
	calls []string
}

func (x *timedExtends) Extend(ctx context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	x.mu.Lock()
	x.calls = append(x.calls, fmt.Sprintf("%v %s", time.Since(x.start), beats[0].Progress))
	x.mu.Unlock()
	return x.Memory.Extend(ctx, beats...)
}

func TestSetProgressSendsAHeartbeatAtMostEveryProgressInterval(t *testing.T) {
	for name, c := range map[string]struct {
		every time.Duration
		want  []string
	}{
		// Progress at 1s, 3s, 4s, 7s and 12s. Not at 1s, within the interval of the attempt's
		// start, nor at 4s, within it of 3s. The handler returns at 19s, before the renewal
		// due 10s after the last heartbeat.
		"interval": {2 * time.Second, []string{"3s 1", "7s 3", "12s 4"}},
		"renewals": {-1, []string{"10s 3"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := &timedExtends{Memory: drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second}), start: time.Now()}
				m.Add("q", 1)
				cfg := quietConfig()
				cfg.ProgressInterval = c.every
				w := drover.NewWorker(m, cfg)
				w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
					for i, at := range []time.Duration{time.Second, 2 * time.Second, time.Second, 3 * time.Second, 5 * time.Second} {
						time.Sleep(at)
						if err := drover.SetProgress(ctx, i); err != nil {
							return err
						}
					}
					time.Sleep(7 * time.Second)
					return nil
				})
				stop := runWorker(t, w)
				time.Sleep(30 * time.Second)
				synctest.Wait()
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				m.mu.Lock()
				defer m.mu.Unlock()
				if !slices.Equal(m.calls, c.want) {
					t.Errorf("heartbeats %q, want %q", m.calls, c.want)
				}
			})
		})
	}
}

// hangingSettles never answers a complete.
type hangingSettles struct {
	*drovertest.Memory
	err chan error
}

func (h *hangingSettles) Complete(ctx context.Context, _ drover.Lease, _ json.RawMessage) error {
	<-ctx.Done()
	h.err <- ctx.Err()
	return ctx.Err()
}

func TestWorkerGivesUpOnAHungSettle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &hangingSettles{Memory: drovertest.NewMemory(drovertest.MemoryConfig{}), err: make(chan error, 1)}
		m.Add("q", 1)
		var settled drover.SettleInfo
		cfg := quietConfig()
		cfg.Hooks.Settled = func(_ context.Context, s drover.SettleInfo) { settled = s }
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(context.Context, *drover.RawJob) error { return nil })
		stop := runWorker(t, w)
		start := time.Now()
		if err := <-m.err; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("complete ended with %v, want its deadline", err)
		}
		if took := time.Since(start); took > time.Minute {
			t.Errorf("complete gave up after %s", took)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(settled.Err, context.DeadlineExceeded) {
			t.Errorf("Settled hook saw %v, want the deadline", settled.Err)
		}
	})
}

type ctxKey struct{}

// settleContexts records the context each settle was made on, and its error then.
type settleContexts struct {
	*drovertest.Memory
	mu   sync.Mutex
	ctxs []context.Context
	errs []error
}

func (s *settleContexts) Fail(ctx context.Context, l drover.Lease, f drover.Failure) error {
	s.mu.Lock()
	s.ctxs = append(s.ctxs, ctx)
	s.errs = append(s.errs, ctx.Err())
	s.mu.Unlock()
	return s.Memory.Fail(ctx, l, f)
}

func TestWorkerSettlesOnTheHandlersContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &settleContexts{Memory: drovertest.NewMemory(drovertest.MemoryConfig{TimeLimit: time.Minute})}
		id := m.Add("q", 1)
		var hooked context.Context
		cfg := quietConfig()
		cfg.Middleware = []drover.Middleware{func(next drover.Handler) drover.Handler {
			return func(ctx context.Context, j *drover.RawJob) error {
				return next(context.WithValue(ctx, ctxKey{}, "span"), j)
			}
		}}
		cfg.Hooks.Settled = func(ctx context.Context, _ drover.SettleInfo) { hooked = ctx }
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			return ctx.Err()
		})
		stop := runWorker(t, w)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if j := m.Job(id); j.State != drover.StateFailed {
			t.Fatalf("job %s, want failed past its time limit", j.State)
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if len(m.ctxs) != 1 {
			t.Fatalf("%d fails, want 1", len(m.ctxs))
		}
		if hooked == nil {
			t.Fatal("Settled hook context is nil")
		}
		for name, got := range map[string]struct {
			ctx context.Context
			err error
		}{"settle": {m.ctxs[0], m.errs[0]}, "Settled hook": {hooked, hooked.Err()}} {
			if got.ctx.Value(ctxKey{}) != "span" || got.err != nil {
				t.Errorf("%s context: value %v, err %v: want middleware's value, not cancelled by the time limit",
					name, got.ctx.Value(ctxKey{}), got.err)
			}
		}
	})
}

// slowExtends takes two seconds over each heartbeat.
type slowExtends struct{ timedExtends }

func (x *slowExtends) Extend(ctx context.Context, beats ...drover.Heartbeat) ([]drover.Extension, error) {
	x.mu.Lock()
	x.calls = append(x.calls, fmt.Sprintf("%v %s", time.Since(x.start), beats[0].Progress))
	x.mu.Unlock()
	time.Sleep(2 * time.Second)
	return x.Memory.Extend(ctx, beats...)
}

func TestSetProgressDuringAHeartbeatIsNotLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &slowExtends{timedExtends{Memory: drovertest.NewMemory(drovertest.MemoryConfig{Lease: 30 * time.Second}), start: time.Now()}}
		m.Add("q", 1)
		cfg := quietConfig()
		cfg.ProgressInterval = 2 * time.Second
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			time.Sleep(11 * time.Second)
			if err := drover.SetProgress(ctx, 1); err != nil {
				return err
			}
			time.Sleep(4 * time.Second)
			return nil
		})
		stop := runWorker(t, w)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		// The renewal at 10s is in flight until 12s; the progress reported at 11s follows it.
		if want := []string{"10s null", "12s 1"}; !slices.Equal(m.calls, want) {
			t.Errorf("heartbeats %q, want %q", m.calls, want)
		}
	})
}

func TestWorkerSettlesWhateverMiddlewareDoes(t *testing.T) {
	for name, mw := range map[string]drover.Middleware{
		// Returns on the time limit while the handler, on its own goroutine, has yet to start.
		"handler on another goroutine": func(next drover.Handler) drover.Handler {
			return func(ctx context.Context, j *drover.RawJob) error {
				done := make(chan error, 1)
				go func() {
					time.Sleep(2 * time.Minute)
					done <- next(ctx, j)
				}()
				select {
				case err := <-done:
					return err
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		},
		"nil context": func(next drover.Handler) drover.Handler {
			return func(_ context.Context, j *drover.RawJob) error {
				return next(nil, j)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := drovertest.NewMemory(drovertest.MemoryConfig{TimeLimit: time.Minute})
				id := m.Add("q", 1)
				cfg := quietConfig()
				cfg.Middleware = []drover.Middleware{mw}
				w := drover.NewWorker(m, cfg)
				w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
					return ctx.Err()
				})
				stop := runWorker(t, w)
				time.Sleep(3 * time.Minute)
				synctest.Wait()
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				if j := m.Job(id); j.State != drover.StateFailed {
					t.Fatalf("job %s, want failed", j.State)
				}
			})
		})
	}
}
