package drover_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

// slowReleases is a transport whose releases take until their deadline.
type slowReleases struct{ *drovertest.Memory }

func (slowReleases) Release(ctx context.Context, _ drover.Lease, _ time.Duration) error {
	<-ctx.Done()
	return ctx.Err()
}

// A handler that returns when cancelled is not stuck while its job settles slowly, and Run
// does not return before that settle ends.
func TestWorkerShutdownWaitsForASlowSettle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := slowReleases{drovertest.NewMemory(drovertest.MemoryConfig{})}
		m.Add("q", 1)
		var returned, settled, settledAfterRun atomic.Bool
		var stuck atomic.Int32
		cfg := quietConfig()
		cfg.ShutdownTimeout = time.Second
		cfg.StuckTimeout = time.Second
		cfg.OnStuck = func(context.Context, *drover.RawJob) { stuck.Add(1) }
		cfg.Hooks.Settled = func(context.Context, drover.SettleInfo) {
			settled.Store(true)
			settledAfterRun.Store(returned.Load())
		}
		w := drover.NewWorker(m, cfg)
		w.Handle("q", func(ctx context.Context, _ *drover.RawJob) error {
			<-ctx.Done()
			return ctx.Err()
		})
		stop := runWorker(t, w)
		synctest.Wait()
		err := stop()
		returned.Store(true)
		if err != nil {
			t.Errorf("Run = %v, want nil: the handler returned when cancelled", err)
		}
		if n := stuck.Load(); n != 0 {
			t.Errorf("OnStuck called %d times", n)
		}
		synctest.Wait()
		if !settled.Load() || settledAfterRun.Load() {
			t.Errorf("Settled hook ran: %v, after Run returned: %v; want before", settled.Load(), settledAfterRun.Load())
		}
	})
}

// lateFetch answers fetches from queue "b" only some time after shutdown begins.
type lateFetch struct {
	*drovertest.Memory
	stopping <-chan struct{}
	after    time.Duration
}

func (l lateFetch) Fetch(ctx context.Context, queue string, limit int) ([]*drover.RawJob, error) {
	if queue == "b" {
		select {
		case <-l.stopping:
			time.Sleep(l.after)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return l.Memory.Fetch(ctx, queue, limit)
}

// ShutdownTimeout counts from when Run's context is done, not from when the last fetch in
// flight answers, and a job such a fetch delivers after it ran out is given back unrun.
func TestWorkerShutdownTimeoutCountsFromShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := drovertest.NewMemory(drovertest.MemoryConfig{})
		mem.Add("a", 1)
		late := mem.Add("b", 1)
		ctx, cancel := context.WithCancel(t.Context())
		cfg := quietConfig()
		cfg.ShutdownTimeout = 5 * time.Second
		cfg.FetchTimeout = time.Minute
		outcomes := map[string]drover.Outcome{}
		cfg.Hooks.Settled = func(_ context.Context, s drover.SettleInfo) { outcomes[s.Job.Queue] = s.Outcome }
		w := drover.NewWorker(lateFetch{mem, ctx.Done(), 10 * time.Second}, cfg)
		var stoppedAt time.Time
		var cancelledAfter time.Duration
		w.Handle("a", func(hctx context.Context, _ *drover.RawJob) error {
			<-hctx.Done()
			cancelledAfter = time.Since(stoppedAt)
			return hctx.Err()
		})
		var ranLate atomic.Bool
		w.Handle("b", func(context.Context, *drover.RawJob) error {
			ranLate.Store(true)
			return nil
		})
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		synctest.Wait()
		stoppedAt = time.Now()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if cancelledAfter != cfg.ShutdownTimeout {
			t.Errorf("running handler cancelled %v after shutdown, want %v", cancelledAfter, cfg.ShutdownTimeout)
		}
		if ranLate.Load() {
			t.Error("a job fetched after ShutdownTimeout ran")
		}
		if got := outcomes["b"]; got != drover.OutcomeReleased {
			t.Errorf("job fetched after ShutdownTimeout settled %q, want released", got)
		}
		if j := mem.Job(late); j.State != drover.StateAvailable {
			t.Errorf("job fetched after ShutdownTimeout is %s, want available", j.State)
		}
	})
}
