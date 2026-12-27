package droverpg

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

// fetchN fetches up to n of the queue's jobs and requires want of them.
func fetchN(t *testing.T, c *Client, queue string, n, want int) []*drover.RawJob {
	t.Helper()
	jobs := fetch(t, c, queue, n)
	if len(jobs) != want {
		t.Fatalf("fetched %d jobs, want %d", len(jobs), want)
	}
	return jobs
}

// A start counts until its slot, a sixtieth of the period wide, ended a period ago.
func TestRateLimit(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 3, RatePeriod: time.Minute})
	for i := range 20 {
		send(t, c, "q", i)
	}
	fetchN(t, c, "q", 2, 2)
	clock.Advance(30 * time.Second)
	fetchN(t, c, "q", 5, 1)
	clock.Advance(30 * time.Second)
	fetchN(t, c, "q", 5, 0)
	// The first two started in a slot that ended a second after them.
	clock.Advance(time.Second - time.Microsecond)
	fetchN(t, c, "q", 5, 0)
	clock.Advance(time.Microsecond)
	fetchN(t, c, "q", 5, 2)
	clock.Advance(30 * time.Second)
	fetchN(t, c, "q", 5, 1)
}

// No period-long span holds more than the limit's starts, however the fetches fall.
func TestRateLimitInAnyPeriod(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	const limit, period = 5, time.Second
	declare(t, c, "q", QueueConfig{RateLimit: limit, RatePeriod: period})
	for i := range 400 {
		send(t, c, "q", i)
	}
	var starts []time.Time
	for step := range 300 {
		for _, j := range fetch(t, c, "q", 1+step%3) {
			starts = append(starts, j.AttemptedAt)
		}
		clock.Advance(time.Duration(1+step*7%23) * time.Millisecond)
	}
	for i := range starts {
		n := 0
		for _, s := range starts[i:] {
			if s.Sub(starts[i]) < period {
				n++
			}
		}
		if n > limit {
			t.Fatalf("%d jobs started in the period from %v", n, starts[i])
		}
	}
	// A busy queue loses at most a slot's width each period.
	elapsed := clock.Now().Sub(starts[0])
	if least := int(elapsed/(period+period/60+50*time.Millisecond)) * limit; len(starts) < least {
		t.Fatalf("%d jobs started in %v, want at least %d", len(starts), elapsed, least)
	}

	var slots int
	if err := pool(t).QueryRow(t.Context(),
		"SELECT cardinality(rate_ends) FROM "+c.Schema()+".queue WHERE name = 'q'").Scan(&slots); err != nil {
		t.Fatal(err)
	}
	if slots > 61 {
		t.Fatalf("the queue keeps %d slots, want no more than a period's 61", slots)
	}
}

// An attempt counts however it ends, and a retry is a start of its own.
func TestRateLimitCountsEveryAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 4, RatePeriod: time.Hour, RetryDelay: -1, Lease: time.Minute})
	for i := range 4 {
		send(t, c, "q", i)
	}
	jobs := fetchN(t, c, "q", 3, 3)
	if err := c.Release(ctx, jobs[0].Lease(), 0); err != nil {
		t.Fatal(err)
	}
	if err := c.Fail(ctx, jobs[1].Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Complete(ctx, jobs[2].Lease(), nil); err != nil {
		t.Fatal(err)
	}
	fetchN(t, c, "q", 4, 1)
	clock.Advance(2 * time.Minute)
	runOnce(t, NewSupervisor(c, SupervisorConfig{}))
	fetchN(t, c, "q", 4, 0)
}

func TestRateLimitWithMaxRunning(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 3, RatePeriod: time.Hour, MaxRunning: 2})
	for i := range 10 {
		send(t, c, "q", i)
	}
	for _, want := range []int{2, 1, 0} {
		for _, j := range fetchN(t, c, "q", 5, want) {
			if err := c.Complete(ctx, j.Lease(), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestRateLimitWithGroups(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 3, RatePeriod: time.Hour, MaxRunningPerGroup: 1})
	for _, g := range []string{"a", "a", "b", "c", "d"} {
		send(t, c, "q", g, drover.Group(g))
	}
	send(t, c, "q", "none")
	fetchN(t, c, "q", 10, 3)
	fetchN(t, c, "q", 10, 0)
}

// A paused queue's fetches neither start nor count anything.
func TestRateLimitPaused(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 2, RatePeriod: time.Hour})
	for i := range 4 {
		send(t, c, "q", i)
	}
	if err := c.PauseQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	fetchN(t, c, "q", 5, 0)
	if err := c.ResumeQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	fetchN(t, c, "q", 5, 2)
}

func TestRateLimitUnderConcurrentFetchers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 5, RatePeriod: time.Hour})
	for i := range 20 {
		send(t, c, "q", i)
	}
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int
	)
	for range 8 {
		wg.Go(func() {
			jobs, err := c.Fetch(ctx, "q", 2)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			total += len(jobs)
			mu.Unlock()
		})
	}
	wg.Wait()
	if total != 5 {
		t.Fatalf("%d jobs started, want the limit's 5", total)
	}
}

// Two fetchers, the second starting while the first's claim is uncommitted: the second must
// count the first's starts.
func TestRateLimitInterleaved(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "does not report lock waits in pg_stat_activity")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 2, RatePeriod: time.Hour})
	for i := range 4 {
		send(t, c, "q", i)
	}
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if got := fetch(t, c.With(tx), "q", 1); len(got) != 1 {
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
	select {
	case jobs := <-second:
		t.Fatalf("second fetcher did not wait for the first; took %d jobs", len(jobs))
	default:
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if jobs := <-second; len(jobs) != 1 {
		t.Fatalf("second fetcher took %d jobs, want the 1 the limit had left", len(jobs))
	}
}

// A fetch in a REPEATABLE READ transaction cannot count a start committed after its
// snapshot, so it fails rather than exceed the rate.
func TestRateLimitRepeatableRead(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "orders snapshots and row locks differently")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 1, RatePeriod: time.Hour})
	send(t, c, "q", 1)
	send(t, c, "q", 2)
	tx, err := pool(t).BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT 1 FROM "+c.Schema()+".queue"); err != nil {
		t.Fatal(err)
	}
	fetchN(t, c, "q", 1, 1)
	jobs, err := c.With(tx).Fetch(ctx, "q", 1)
	if !raced(err) {
		t.Fatalf("fetch in a stale snapshot took %d jobs, err = %v; want a serialization failure", len(jobs), err)
	}
}

// Changing the period keeps the starts already counted.
func TestRateLimitRedeclared(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{QueueDefaults: QueueConfig{RatePeriod: time.Minute}})
	declare(t, c, "q", QueueConfig{RateLimit: 2})
	for i := range 6 {
		send(t, c, "q", i)
	}
	fetchN(t, c, "q", 5, 2)
	declare(t, c, "q", QueueConfig{RateLimit: 3, RatePeriod: time.Hour})
	q, err := c.Queue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if q.Config.RateLimit != 3 || q.Config.RatePeriod != time.Hour {
		t.Fatalf("config = %+v, want a rate of 3 an hour", q.Config)
	}
	clock.Advance(2 * time.Minute)
	fetchN(t, c, "q", 5, 1)
	declare(t, c, "q", QueueConfig{RateLimit: -1})
	if q, err := c.Queue(ctx, "q"); err != nil || q.Config.RateLimit != -1 || q.Config.RatePeriod != 0 {
		t.Fatalf("without a limit: %+v, %v", q, err)
	}
	fetchN(t, c, "q", 5, 3)
}

func TestRateLimitRejects(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	for _, cfg := range []QueueConfig{
		{RateLimit: 1},
		{RateLimit: 1, RatePeriod: -time.Second},
		{RateLimit: 1, RatePeriod: time.Microsecond},
	} {
		if err := c.DeclareQueue(t.Context(), "q", cfg); !errors.Is(err, drover.ErrInvalid) {
			t.Errorf("%+v: err = %v, want ErrInvalid", cfg, err)
		}
	}
	declare(t, c, "q", QueueConfig{RateLimit: -1, RatePeriod: -time.Second})
}

// A clock behind the last claim's still counts that claim's starts.
func TestRateLimitClockBehind(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RateLimit: 2, RatePeriod: time.Minute})
	// Due by the clock behind as well, which takes only what it finds due.
	for i := range 4 {
		send(t, c, "q", i, drover.At(clock.Now().Add(-10*time.Minute)))
	}
	fetchN(t, c, "q", 1, 1)
	clock.Advance(-10 * time.Minute)
	fetchN(t, c, "q", 5, 1)
	clock.Advance(10*time.Minute + 30*time.Second)
	fetchN(t, c, "q", 5, 0)
}
