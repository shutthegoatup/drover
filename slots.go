package drover

import (
	"context"
	"slices"
	"sync"
)

// slots is WorkerConfig.Concurrency: the handlers a worker may run at once across its
// queues. A freed slot goes to the waiting queue that runs the fewest jobs for its weight,
// so a busy queue cannot keep one with a lighter load waiting behind it.
type slots struct {
	mu      sync.Mutex
	free    int
	running map[*registration]int
	waiting []*slotWaiter
}

type slotWaiter struct {
	r         *registration
	want, got int
	ready     chan struct{}
}

func newSlots(n int) *slots {
	return &slots{free: n, running: make(map[*registration]int)}
}

// acquire waits for up to want slots for r, and returns how many it got: at least one,
// unless ctx is done first.
func (s *slots) acquire(ctx context.Context, r *registration, want int) int {
	s.mu.Lock()
	sw := &slotWaiter{r: r, want: want, ready: make(chan struct{})}
	s.waiting = append(s.waiting, sw)
	s.hand()
	s.mu.Unlock()
	select {
	case <-sw.ready:
		return sw.got
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := slices.Index(s.waiting, sw); i >= 0 {
		s.waiting = slices.Delete(s.waiting, i, i+1)
	}
	if sw.got > 0 {
		s.give(r, sw.got)
	}
	return 0
}

// release returns n of r's slots.
func (s *slots) release(r *registration, n int) {
	if n == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.give(r, n)
}

func (s *slots) give(r *registration, n int) {
	s.free += n
	s.running[r] -= n
	s.hand()
}

// hand deals free slots one at a time, each to the waiter whose queue runs the fewest jobs
// for its weight, the longest waiting first among equals. A waiter given any is woken:
// it fetches with what there is rather than wait for the rest.
func (s *slots) hand() {
	for s.free > 0 && len(s.waiting) > 0 {
		best := 0
		for i, sw := range s.waiting[1:] {
			if s.running[sw.r]*s.waiting[best].r.weight < s.running[s.waiting[best].r]*sw.r.weight {
				best = i + 1
			}
		}
		sw := s.waiting[best]
		sw.got++
		s.running[sw.r]++
		s.free--
		if sw.got == sw.want {
			s.waiting = slices.Delete(s.waiting, best, best+1)
			close(sw.ready)
		}
	}
	s.waiting = slices.DeleteFunc(s.waiting, func(sw *slotWaiter) bool {
		if sw.got > 0 {
			close(sw.ready)
			return true
		}
		return false
	})
}
