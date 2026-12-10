package drover

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"
)

// endless is a transport with a backlog in every queue, each fetch taking latency.
type endless struct{ latency time.Duration }

func (e endless) Fetch(ctx context.Context, queue string, limit int) ([]*RawJob, error) {
	time.Sleep(e.latency)
	now := time.Now()
	jobs := make([]*RawJob, limit)
	for i := range jobs {
		jobs[i] = &RawJob{Queue: queue, Attempt: 1, AttemptedAt: now, LeaseExpiresAt: now.Add(time.Minute)}
		jobs[i].ID = uuid.NewV7()
	}
	return jobs, nil
}
func (endless) Extend(context.Context, ...Heartbeat) ([]Extension, error) { return nil, nil }
func (endless) Complete(context.Context, Lease, json.RawMessage) error    { return nil }
func (endless) Fail(context.Context, Lease, Failure) error                { return nil }
func (endless) Release(context.Context, Lease, time.Duration) error       { return nil }
func (endless) Cancel(context.Context, Lease, json.RawMessage) error      { return nil }

// Jobs shorter than a fetch once shared slots one to one whatever the weights: the queue
// between fetches lost every slot freed meanwhile.
func TestWeightsHoldForShortJobs(t *testing.T) {
	for _, run := range []time.Duration{5 * time.Millisecond, 200 * time.Millisecond} {
		synctest.Test(t, func(t *testing.T) {
			w := NewWorker(endless{2 * time.Millisecond}, WorkerConfig{
				Concurrency: 8, NoSupervisor: true, Logger: slog.New(slog.DiscardHandler),
			})
			var heavy, light atomic.Int64
			for _, q := range []struct {
				n      *atomic.Int64
				weight int
			}{{&heavy, 3}, {&light, 1}} {
				w.Handle(fmt.Sprint(q.weight), func(context.Context, *RawJob) error {
					q.n.Add(1)
					time.Sleep(run)
					return nil
				}, Concurrency(8), Weight(q.weight))
			}
			ctx, cancel := context.WithTimeout(t.Context(), 1000*run)
			defer cancel()
			if err := w.Run(ctx); err != nil {
				t.Fatal(err)
			}
			if ratio := float64(heavy.Load()) / float64(light.Load()); ratio < 2.5 || ratio > 3.5 {
				t.Errorf("jobs of %v: ran %d of weight 3 and %d of weight 1, ratio %.2f, want 3", run, heavy.Load(), light.Load(), ratio)
			}
		})
	}
}

func TestSlotsShareByWeight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSlots(0)
		heavy, light := &registration{queue: "heavy", weight: 2, concurrency: 10}, &registration{queue: "light", weight: 1, concurrency: 10}
		got := make(map[*registration]int)
		done := make(chan struct{})
		for _, r := range []*registration{heavy, light} {
			go func() {
				n := s.acquire(t.Context(), r, 10, true)
				s.mu.Lock()
				got[r] = n
				s.mu.Unlock()
				done <- struct{}{}
			}()
		}
		synctest.Wait()
		// Six freed at once are dealt two to one.
		s.mu.Lock()
		s.free = 6
		s.hand()
		s.mu.Unlock()
		<-done
		<-done
		if got[heavy] != 4 || got[light] != 2 {
			t.Fatalf("dealt %d to heavy and %d to light, want 4 and 2", got[heavy], got[light])
		}

		// A slot light gives back goes to light again, though heavy waited longer: heavy
		// already runs its share.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ch := make(chan *registration, 2)
		for _, r := range []*registration{heavy, light} {
			go func() {
				if s.acquire(ctx, r, 1, true) > 0 {
					ch <- r
				}
			}()
			synctest.Wait()
		}
		s.release(light, 1, false)
		if r := <-ch; r != light {
			t.Fatalf("the freed slot went to %s, want light", r.queue)
		}
	})
}

// A queue polling after finding none waits its turn but is kept no slots while it fetches.
func TestSlotsKeepNoneForAPoll(t *testing.T) {
	s := newSlots(2)
	idle := &registration{queue: "idle", weight: 1, concurrency: 4}
	if n := s.acquire(t.Context(), idle, 1, false); n != 1 {
		t.Fatalf("poll got %d slots", n)
	}
	if s.kept[idle] != 0 || s.free != 1 {
		t.Fatalf("kept %d and left %d free for a poll, want none kept", s.kept[idle], s.free)
	}
	s.release(idle, 1, true)
	if s.free != 2 {
		t.Fatalf("free %d after the poll, want 2", s.free)
	}
}

func TestSlotsGivenBackOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSlots(1)
		r := &registration{queue: "q", weight: 1, concurrency: 5}
		if n := s.acquire(t.Context(), r, 5, true); n != 1 {
			t.Fatalf("got %d of 1 free slot", n)
		}
		ctx, cancel := context.WithCancel(t.Context())
		ch := make(chan int)
		go func() { ch <- s.acquire(ctx, r, 1, true) }()
		synctest.Wait()
		cancel()
		if n := <-ch; n != 0 {
			t.Fatalf("cancelled acquire got %d", n)
		}
		s.release(r, 1, false)
		if s.kept[r] != 1 {
			t.Fatalf("kept %d for the queue's backlog, want the slot it gave up", s.kept[r])
		}
		// As a stopping fetch loop does.
		s.release(r, 0, true)
		if s.free != 1 || s.running[r] != 0 || s.kept[r] != 0 || len(s.waiting) != 0 {
			t.Fatalf("free %d, running %d, waiting %d; want all given back", s.free, s.running[r], len(s.waiting))
		}
	})
}
