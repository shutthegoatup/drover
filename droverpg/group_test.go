package droverpg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

// ids returns the ids of the jobs, sorted, to compare what a fetch took.
func ids(jobs []*drover.RawJob) []uuid.UUID {
	out := make([]uuid.UUID, len(jobs))
	for i, j := range jobs {
		out[i] = j.ID
	}
	slices.SortFunc(out, uuid.UUID.Compare)
	return out
}

func sortedIDs(sent ...drover.Sent) []uuid.UUID {
	out := make([]uuid.UUID, len(sent))
	for i, s := range sent {
		out[i] = s.ID
	}
	slices.SortFunc(out, uuid.UUID.Compare)
	return out
}

func TestGroupLimit(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 1})
	a1 := send(t, c, "q", 1, drover.Group("a"))
	a2 := send(t, c, "q", 2, drover.Group("a"))
	b1 := send(t, c, "q", 3, drover.Group("b"))
	u1 := send(t, c, "q", 4)
	u2 := send(t, c, "q", 5)

	first := fetch(t, c, "q", 10)
	if got, want := ids(first), sortedIDs(a1, b1, u1, u2); !slices.Equal(got, want) {
		t.Fatalf("first fetch took %v, want %v: one of each group and every unkeyed job", got, want)
	}
	for _, j := range first {
		if j.ID == a1.ID && j.Group != "a" {
			t.Errorf("fetched job's group = %q, want a", j.Group)
		}
	}
	if got := fetch(t, c, "q", 10); len(got) != 0 {
		t.Fatalf("a fetch while each group runs its one took %d jobs", len(got))
	}
	for _, j := range first {
		if j.ID == a1.ID {
			complete(t, c, j)
		}
	}
	if j := fetchOne(t, c, "q"); j.ID != a2.ID {
		t.Fatalf("after a's first completed, fetched %s, want a's second", j.ID)
	}
}

func TestGroupLimitWithMaxRunning(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunning: 3, MaxRunningPerGroup: 2})
	for _, g := range []string{"a", "a", "a", "b", "b", "b"} {
		send(t, c, "q", g, drover.Group(g))
	}
	if got := fetch(t, c, "q", 10); len(got) != 3 {
		t.Fatalf("fetched %d jobs, want MaxRunning's 3", len(got))
	}
	if got := fetch(t, c, "q", 10); len(got) != 0 {
		t.Fatalf("fetched %d more jobs past MaxRunning", len(got))
	}
}

// With a limit of 1 a group's jobs start one at a time, by priority, then in the order sent.
func TestGroupRunsInOrder(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 1})
	var want []uuid.UUID
	low := send(t, c, "q", "low", drover.Group("chain"))
	for i := range 4 {
		want = append(want, send(t, c, "q", i, drover.Group("chain"), drover.Priority(1)).ID)
	}
	want = append(want, low.ID)
	var got []uuid.UUID
	for range want {
		jobs := fetch(t, c, "q", 10)
		if len(jobs) != 1 {
			t.Fatalf("fetched %d of the group's jobs at once, want 1", len(jobs))
		}
		got = append(got, jobs[0].ID)
		complete(t, c, jobs[0])
	}
	if !slices.Equal(got, want) {
		t.Fatalf("ran %v, want %v", got, want)
	}
}

// Fetches of one job at a time take the groups in turn, however many jobs each has waiting.
func TestGroupsTakeTurns(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 10})
	for range 4 {
		send(t, c, "q", 0, drover.Group("b"))
		send(t, c, "q", 0, drover.Group("a"))
	}
	send(t, c, "q", 0, drover.Group("c"))
	send(t, c, "q", 0)
	var got []string
	for range 7 {
		got = append(got, fetchOne(t, c, "q").Group)
	}
	if want := []string{"a", "b", "c", "", "a", "b", "a"}; !slices.Equal(got, want) {
		t.Fatalf("fetched from groups %q, want %q", got, want)
	}
}

// A group at its limit with a backlog does not hold back another group's job.
func TestGroupBacklogDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 1})
	msgs := make([]drover.Message, 500)
	for i := range msgs {
		msgs[i] = drover.Message{Queue: "q", Data: i, Options: []drover.SendOption{drover.Group("big"), drover.Priority(10)}}
	}
	if _, err := c.SendMany(t.Context(), msgs...); err != nil {
		t.Fatal(err)
	}
	if j := fetchOne(t, c, "q"); j.Group != "big" {
		t.Fatalf("fetched from group %q, want big", j.Group)
	}
	small := send(t, c, "q", 0, drover.Group("small"))
	if j := fetchOne(t, c, "q"); j.ID != small.ID {
		t.Fatalf("fetched %s from group %q, want small's job behind big's backlog", j.ID, j.Group)
	}
}

func TestGroupLimitUnderConcurrentFetchers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 2})
	for i := range 30 {
		send(t, c, "q", i, drover.Group(fmt.Sprint("g", i%3)))
	}
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		running = map[string]int{}
	)
	for range 16 {
		wg.Go(func() {
			jobs, err := c.Fetch(ctx, "q", 2)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			for _, j := range jobs {
				running[j.Group]++
			}
			mu.Unlock()
		})
	}
	wg.Wait()
	if want := map[string]int{"g0": 2, "g1": 2, "g2": 2}; fmt.Sprint(running) != fmt.Sprint(want) {
		t.Fatalf("running by group %v, want %v", running, want)
	}
}

// A second fetch that starts while the first's claim is uncommitted waits for it, and then
// sees the group full.
func TestGroupLimitInterleaved(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "does not report lock waits in pg_stat_activity")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 1})
	send(t, c, "q", 1, drover.Group("a"))
	send(t, c, "q", 2, drover.Group("a"))

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if got := fetch(t, c.With(tx), "q", 5); len(got) != 1 {
		t.Fatalf("first fetcher took %d jobs, want 1", len(got))
	}
	second := make(chan []*drover.RawJob, 1)
	go func() {
		jobs, err := c.Fetch(context.WithoutCancel(ctx), "q", 5)
		if err != nil {
			t.Error(err)
		}
		second <- jobs
	}()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if jobs := <-second; len(jobs) != 0 {
		t.Fatalf("second fetcher took %d jobs while the group's one ran", len(jobs))
	}
}

// Every way a running job stops running frees its group's slot.
func TestGroupSlotFreedBySettles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 1, Lease: time.Minute, RetryDelay: time.Hour})
	ends := map[string]func(j *drover.RawJob){
		"complete": func(j *drover.RawJob) { complete(t, c, j) },
		"fail": func(j *drover.RawJob) {
			if err := c.Fail(ctx, j.Lease(), drover.Failure{}); err != nil {
				t.Fatal(err)
			}
		},
		"release": func(j *drover.RawJob) {
			if err := c.Release(ctx, j.Lease(), time.Hour); err != nil {
				t.Fatal(err)
			}
		},
		"cancel job": func(j *drover.RawJob) {
			if _, err := c.CancelJob(ctx, j.ID); err != nil {
				t.Fatal(err)
			}
		},
		"lease expiry": func(*drover.RawJob) {
			clock.Advance(2 * time.Minute)
			runOnce(t, NewSupervisor(c, SupervisorConfig{}))
		},
	}
	for name, end := range ends {
		send(t, c, "q", 1, drover.Group(name))
		send(t, c, "q", 2, drover.Group(name))
		j := fetchOne(t, c, "q")
		if got := fetch(t, c, "q", 5); len(got) != 0 {
			t.Fatalf("%s: fetched %d jobs while the group's first ran", name, len(got))
		}
		end(j)
		next := fetchOne(t, c, "q")
		if next.Group != name || next.ID == j.ID {
			t.Fatalf("%s: fetched %s of group %q, want the group's second job", name, next.ID, next.Group)
		}
		complete(t, c, next)
	}
}

func TestGroupPausedQueue(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunningPerGroup: 1})
	send(t, c, "q", 1, drover.Group("a"))
	if err := c.PauseQueue(t.Context(), "q"); err != nil {
		t.Fatal(err)
	}
	if got := fetch(t, c, "q", 5); len(got) != 0 {
		t.Fatalf("fetched %d jobs from a paused queue", len(got))
	}
}

// The group is kept through a retry and on the dead-letter copy, and a debounce replaces it.
func TestGroupIsKept(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "dead", QueueConfig{MaxRunningPerGroup: 1})
	declare(t, c, "q", QueueConfig{MaxAttempts: 2, RetryDelay: -1, DeadLetter: "dead", MaxRunningPerGroup: 1})
	sent := send(t, c, "q", 1, drover.Group("acme"))
	for range 2 {
		j := fetchOne(t, c, "q")
		if j.Group != "acme" {
			t.Fatalf("attempt %d has group %q", j.Attempt, j.Group)
		}
		if err := c.Fail(ctx, j.Lease(), drover.Failure{}); err != nil {
			t.Fatal(err)
		}
	}
	wantState(t, c, sent.ID, drover.StateFailed)
	if d := fetchOne(t, c, "dead"); d.Group != "acme" || d.Origin == nil || d.Origin.ID != sent.ID {
		t.Fatalf("dead-letter copy = %+v", d)
	}

	first := send(t, c, "q", 1, drover.Debounce("d"), drover.Group("old"))
	send(t, c, "q", 2, drover.Debounce("d"), drover.Group("new"))
	if j := getJob(t, c, first.ID); j.Group != "new" {
		t.Fatalf("debounced job's group = %q, want the newest send's", j.Group)
	}
	send(t, c, "q", 3, drover.Debounce("d"))
	if j := getJob(t, c, first.ID); j.Group != "" {
		t.Fatalf("a debounce without a group left group %q", j.Group)
	}
}

func TestGroupRejects(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	for name, g := range map[string]string{
		"empty":    "",
		"too long": strings.Repeat("é", 65),
		"NUL":      "a\x00b",
		"invalid":  "\xff",
	} {
		if _, err := c.Send(t.Context(), "q", 1, drover.Group(g)); !errors.Is(err, drover.ErrInvalid) {
			t.Errorf("%s group: err = %v, want ErrInvalid", name, err)
		}
	}
	if _, err := c.Send(t.Context(), "q", 1, drover.Group(strings.Repeat("g", 128))); err != nil {
		t.Errorf("a group of 128 bytes: %v", err)
	}
}

func TestScheduleGroup(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	if err := c.PutSchedule(t.Context(), Schedule{Name: "s", Queue: "q", Cron: "* * * * *", Group: "acme"}); err != nil {
		t.Fatal(err)
	}
	scheds, err := c.Schedules(t.Context())
	if err != nil || len(scheds) != 1 || scheds[0].Group != "acme" {
		t.Fatalf("schedules = %+v, %v", scheds, err)
	}
	s := NewSupervisor(c, SupervisorConfig{})
	runOnce(t, s)
	clock.Advance(time.Minute)
	runOnce(t, s)
	if j := fetchOne(t, c, "q"); j.Group != "acme" {
		t.Fatalf("scheduled job's group = %q, want the schedule's", j.Group)
	}
	if err := c.PutSchedule(t.Context(), Schedule{Name: "s", Queue: "q", Cron: "* * * * *", Group: "\xff"}); !errors.Is(err, drover.ErrInvalid) {
		t.Fatalf("a schedule with an invalid group: err = %v, want ErrInvalid", err)
	}
}
