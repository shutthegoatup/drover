package drover

import (
	"context"
	"testing"
	"testing/synctest"
)

func TestSlotsShareByWeight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSlots(0)
		heavy, light := &registration{queue: "heavy", weight: 2}, &registration{queue: "light", weight: 1}
		got := make(map[*registration]int)
		done := make(chan struct{})
		for _, r := range []*registration{heavy, light} {
			go func() {
				n := s.acquire(t.Context(), r, 10)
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
				if s.acquire(ctx, r, 1) > 0 {
					ch <- r
				}
			}()
			synctest.Wait()
		}
		s.release(light, 1)
		if r := <-ch; r != light {
			t.Fatalf("the freed slot went to %s, want light", r.queue)
		}
	})
}

func TestSlotsGivenBackOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSlots(1)
		r := &registration{queue: "q", weight: 1}
		if n := s.acquire(t.Context(), r, 5); n != 1 {
			t.Fatalf("got %d of 1 free slot", n)
		}
		ctx, cancel := context.WithCancel(t.Context())
		ch := make(chan int)
		go func() { ch <- s.acquire(ctx, r, 1) }()
		synctest.Wait()
		cancel()
		if n := <-ch; n != 0 {
			t.Fatalf("cancelled acquire got %d", n)
		}
		s.release(r, 1)
		if s.free != 1 || s.running[r] != 0 || len(s.waiting) != 0 {
			t.Fatalf("free %d, running %d, waiting %d; want all given back", s.free, s.running[r], len(s.waiting))
		}
	})
}
