package drover

import (
	"context"
	"slices"
	"sync"
)

// slots is WorkerConfig.Concurrency: the handlers a worker may run at once across its
// queues. A freed slot goes to the queue with a backlog that runs the fewest jobs for its
// weight, so a busy queue cannot keep one with a lighter load waiting behind it.
//
// A queue has a backlog from when it asks for slots, other than to poll after finding
// none, until a fetch finds fewer jobs than it asked for. A slot it wins while fetching is kept for it until it asks again; were only
// the queues waiting at that moment considered, the one between fetches would lose every
// slot freed meanwhile, and with jobs shorter than a fetch the weights would come to
// nothing.
type slots struct {
	mu      sync.Mutex
	free    int
	running map[*registration]int // including kept
	kept    map[*registration]int
	backlog map[*registration]bool
	waiting []*slotWaiter
}

type slotWaiter struct {
	r         *registration
	want, got int
	ready     chan struct{}
}

func newSlots(n int) *slots {
	return &slots{
		free:    n,
		running: make(map[*registration]int),
		kept:    make(map[*registration]int),
		backlog: make(map[*registration]bool),
	}
}

// acquire waits for up to want slots for r, and returns how many it got: at least one,
// unless ctx is done first. backlog says r expects jobs, so that slots freed while it
// fetches are kept for it; a queue polling after an empty fetch does not.
func (s *slots) acquire(ctx context.Context, r *registration, want int, backlog bool) int {
	s.mu.Lock()
	if backlog {
		s.backlog[r] = true
	}
	if n := min(s.kept[r], want); n > 0 {
		s.kept[r] -= n
		s.mu.Unlock()
		return n
	}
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
	s.give(r, sw.got)
	return 0
}

// release returns n of r's slots. drained says r's last fetch found fewer jobs than it
// asked for, or failed, so it has no backlog to keep slots for.
func (s *slots) release(r *registration, n int, drained bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if drained {
		s.backlog[r] = false
		n += s.kept[r]
		s.kept[r] = 0
	}
	s.give(r, n)
}

func (s *slots) give(r *registration, n int) {
	s.free += n
	s.running[r] -= n
	s.hand()
}

// hand deals free slots one at a time, each to the queue with a backlog that runs the
// fewest jobs for its weight, a waiting one first among equals and then the longest
// waiting. A waiter given any is woken: it fetches with what there is rather than wait
// for the rest.
func (s *slots) hand() {
	for s.free > 0 {
		var best *registration
		consider := func(r *registration) {
			if s.running[r] < r.concurrency && (best == nil || s.before(r, best)) {
				best = r
			}
		}
		for r, ok := range s.backlog {
			if ok {
				consider(r)
			}
		}
		for _, sw := range s.waiting {
			consider(sw.r)
		}
		if best == nil {
			break
		}
		s.free--
		s.running[best]++
		i := slices.IndexFunc(s.waiting, func(sw *slotWaiter) bool { return sw.r == best })
		if i < 0 {
			s.kept[best]++
			continue
		}
		sw := s.waiting[i]
		sw.got++
		if sw.got == sw.want {
			s.waiting = slices.Delete(s.waiting, i, i+1)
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

// before reports whether a should be dealt a slot ahead of b.
func (s *slots) before(a, b *registration) bool {
	if x, y := s.running[a]*b.weight, s.running[b]*a.weight; x != y {
		return x < y
	}
	ia := slices.IndexFunc(s.waiting, func(sw *slotWaiter) bool { return sw.r == a })
	ib := slices.IndexFunc(s.waiting, func(sw *slotWaiter) bool { return sw.r == b })
	switch {
	case ia < 0:
		return false
	case ib < 0:
		return true
	}
	return ia < ib
}
