package droverpg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

func TestLeaseLifecycle(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: 30 * time.Second, TimeLimit: time.Minute})
	sent := send(t, c, "q", map[string]int{"n": 1})

	jobs := fetch(t, c, "q", 10)
	if len(jobs) != 1 {
		t.Fatalf("fetched %d jobs, want 1", len(jobs))
	}
	j := jobs[0]
	if j.ID != sent.ID || j.State != drover.StateRunning || j.Attempt != 1 {
		t.Fatalf("fetched %+v", j)
	}
	if got := j.LeaseExpiresAt.Sub(j.AttemptedAt); got != 30*time.Second {
		t.Errorf("lease = %v, want 30s", got)
	}
	if got := j.DeadlineAt.Sub(j.AttemptedAt); got != time.Minute {
		t.Errorf("time limit = %v, want 1m", got)
	}
	if again := fetch(t, c, "q", 10); len(again) != 0 {
		t.Fatalf("a leased job was fetched again: %v", again)
	}

	out := json.RawMessage(`{"ok":true}`)
	if err := c.Complete(t.Context(), j.Lease(), out); err != nil {
		t.Fatal(err)
	}
	done := getJob(t, c, j.ID)
	if done.State != drover.StateCompleted || string(done.Output) != `{"ok": true}` || done.FinishedAt.IsZero() {
		t.Fatalf("completed job = %+v", done)
	}
}

func TestSettleIsFenced(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "other", QueueConfig{})
	send(t, c, "q", 1)
	j := fetchOne(t, c, "q")

	stale := j.Lease()
	stale.Attempt--
	wrongQueue := j.Lease()
	wrongQueue.Queue = "other"

	settles := map[string]func(drover.Lease) error{
		"complete": func(l drover.Lease) error { return c.Complete(ctx, l, nil) },
		"fail":     func(l drover.Lease) error { return c.Fail(ctx, l, drover.Failure{}) },
		"release":  func(l drover.Lease) error { return c.Release(ctx, l, 0) },
		"cancel":   func(l drover.Lease) error { return c.Cancel(ctx, l, nil) },
	}
	for name, settle := range settles {
		for _, l := range []drover.Lease{stale, wrongQueue} {
			if err := settle(l); !errors.Is(err, drover.ErrLeaseLost) {
				t.Errorf("%s with %+v: err = %v, want ErrLeaseLost", name, l, err)
			}
		}
	}
	if got := getJob(t, c, j.ID); got.State != drover.StateRunning {
		t.Fatalf("stale settles changed the job to %s", got.State)
	}
}

// A settle repeated after it succeeded succeeds again; any other settle of that attempt
// gets ErrLeaseLost.
func TestRepeatedSettle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	settles := map[string]func(c *Client, l drover.Lease) error{
		"complete": func(c *Client, l drover.Lease) error { return c.Complete(ctx, l, nil) },
		"fail":     func(c *Client, l drover.Lease) error { return c.Fail(ctx, l, drover.Failure{}) },
		"release":  func(c *Client, l drover.Lease) error { return c.Release(ctx, l, time.Minute) },
		"cancel":   func(c *Client, l drover.Lease) error { return c.Cancel(ctx, l, nil) },
	}
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	for first, settle := range settles {
		for second, again := range settles {
			t.Run(first+" then "+second, func(t *testing.T) {
				send(t, c, "q", 1)
				l := fetchOne(t, c, "q").Lease()
				if err := settle(c, l); err != nil {
					t.Fatal(err)
				}
				err := again(c, l)
				if first == second && err != nil {
					t.Errorf("repeated: %v", err)
				}
				if first != second && !errors.Is(err, drover.ErrLeaseLost) {
					t.Errorf("err = %v, want ErrLeaseLost", err)
				}
			})
		}
	}
}

func TestFailAfterExpiryIsLost(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Minute})
	send(t, c, "q", 1)
	l := fetchOne(t, c, "q").Lease()
	clock.Advance(time.Minute)
	runOnce(t, NewSupervisor(c, SupervisorConfig{}))
	if err := c.Fail(t.Context(), l, drover.Failure{}); !errors.Is(err, drover.ErrLeaseLost) {
		t.Fatalf("Fail after the lease expired: err = %v, want ErrLeaseLost", err)
	}
}

func TestFailRetriesWithBackoff(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 3, RetryDelay: 10 * time.Second, RetryDelayMax: 25 * time.Second})
	send(t, c, "q", 1)
	s := NewSupervisor(c, SupervisorConfig{})

	// Failure n waits RetryDelay·2ⁿ⁻¹ plus up to as much again, capped at RetryDelayMax.
	bounds := [][2]time.Duration{{10 * time.Second, 20 * time.Second}, {20 * time.Second, 25 * time.Second}}
	for i, b := range bounds {
		j := fetchOne(t, c, "q")
		if err := c.Fail(t.Context(), j.Lease(), drover.Failure{Error: drover.ErrorJSON(errors.New("boom"))}); err != nil {
			t.Fatal(err)
		}
		got := getJob(t, c, j.ID)
		wait := got.RunAt.Sub(clock.Now())
		if got.State != drover.StateScheduled || got.Failures != i+1 || wait < b[0] || wait > b[1] {
			t.Fatalf("after failure %d: state %s, failures %d, wait %v; want scheduled, %d, %v-%v",
				i+1, got.State, got.Failures, wait, i+1, b[0], b[1])
		}
		if len(fetch(t, c, "q", 1)) != 0 {
			t.Fatal("a retrying job was fetched before its delay")
		}
		clock.Advance(wait)
		if err := s.RunOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	j := fetchOne(t, c, "q")
	if err := c.Fail(t.Context(), j.Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	if got := getJob(t, c, j.ID); got.State != drover.StateFailed || got.Failures != 3 || got.Attempt != 3 {
		t.Fatalf("after the last failure: %+v", got)
	}
}

func TestFailRetryAfterOverridesBackoff(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	j := fetchOne(t, c, "q")
	if err := c.Fail(t.Context(), j.Lease(), drover.Failure{RetryAfter: 3 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	if got := getJob(t, c, j.ID).RunAt.Sub(clock.Now()); got != 3*time.Minute {
		t.Fatalf("retry in %v, want 3m", got)
	}
}

func TestEveryFailedAttemptKeepsItsError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 3, RetryDelay: -1, DeadLetter: "dead"})
	sent := send(t, c, "q", 1)

	by := func(worker string) *drover.RawJob {
		t.Helper()
		jobs, err := c.Fetch(drover.WithWorkerID(ctx, worker), "q", 1)
		if err != nil || len(jobs) != 1 {
			t.Fatalf("fetched %d jobs, %v", len(jobs), err)
		}
		if jobs[0].AttemptedBy != worker {
			t.Fatalf("attempted by %q, want %q", jobs[0].AttemptedBy, worker)
		}
		return jobs[0]
	}
	failAt := []time.Time{clock.Now()}
	if err := c.Fail(ctx, by("w1").Lease(), drover.Failure{Error: json.RawMessage(`{"n": 1}`)}); err != nil {
		t.Fatal(err)
	}
	by("w2")
	clock.Advance(2 * time.Minute)
	failAt = append(failAt, clock.Now())
	if err := NewSupervisor(c, SupervisorConfig{}).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	failAt = append(failAt, clock.Now())
	if err := c.Fail(ctx, by("w3").Lease(), drover.Failure{Error: json.RawMessage(`{"n": 3}`)}); err != nil {
		t.Fatal(err)
	}

	j := getJob(t, c, sent.ID)
	if j.State != drover.StateFailed || len(j.Errors) != 3 {
		t.Fatalf("job = %s with errors %+v, want failed with three", j.State, j.Errors)
	}
	for i, e := range j.Errors {
		if want := fmt.Sprintf("w%d", i+1); e.Attempt != i+1 || !e.At.Equal(failAt[i]) || e.Worker != want {
			t.Errorf("error %d = attempt %d at %v by %q, want attempt %d at %v by %q", i, e.Attempt, e.At, e.Worker, i+1, failAt[i], want)
		}
	}
	if string(j.Errors[0].Error) != `{"n": 1}` || string(j.Errors[2].Error) != `{"n": 3}` || string(j.Error) != `{"n": 3}` {
		t.Errorf("errors = %s, %s; latest %s", j.Errors[0].Error, j.Errors[2].Error, j.Error)
	}
	if len(j.Errors[1].Error) == 0 {
		t.Error("the expired attempt recorded no error")
	}
	d := fetchOne(t, c, "dead")
	if d.Origin == nil || !slices.EqualFunc(d.Origin.Errors, j.Errors, func(a, b drover.AttemptError) bool {
		return a.Attempt == b.Attempt && a.At.Equal(b.At) && a.Worker == b.Worker && string(a.Error) == string(b.Error)
	}) {
		t.Fatalf("dead letter's origin = %+v, want the origin's every error", d.Origin)
	}
	if len(d.Errors) != 0 {
		t.Errorf("the dead letter has errors of its own: %+v", d.Errors)
	}
	typed, err := drover.Decode[int](d)
	if err != nil || len(typed.Origin.Errors) != 3 {
		t.Fatalf("decoded dead letter = %+v, %v", typed, err)
	}
	if typed, err := drover.Decode[int](j); err != nil || len(typed.Errors) != 3 {
		t.Fatalf("decoded job's errors = %+v, %v; want three", typed.Errors, err)
	}

	bare := send(t, c, "q", 1)
	if err := c.Fail(ctx, fetchOne(t, c, "q").Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	if errs := getJob(t, c, bare.ID).Errors; len(errs) != 1 || errs[0].Error != nil {
		t.Errorf("a failure without an error = %+v, want one entry with no error", errs)
	}
}

func TestExhaustedJobGoesToDeadLetterQueue(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 1, DeadLetter: "dead"})
	sent := send(t, c, "q", map[string]string{"photo": "a.jpg"}, drover.Priority(4))
	j := fetchOne(t, c, "q")
	reason := json.RawMessage(`{"message":"corrupt"}`)
	if err := c.Fail(t.Context(), j.Lease(), drover.Failure{Error: reason}); err != nil {
		t.Fatal(err)
	}

	dead := fetch(t, c, "dead", 1)
	if len(dead) != 1 {
		t.Fatal("no job in the dead-letter queue")
	}
	d := dead[0]
	if d.Origin == nil || d.Origin.ID != sent.ID || d.Origin.Queue != "q" || string(d.Origin.Error) != `{"message": "corrupt"}` {
		t.Fatalf("origin = %+v", d.Origin)
	}
	if string(d.Data) != `{"photo": "a.jpg"}` || d.Priority != 4 {
		t.Fatalf("dead-letter job = %+v", d)
	}
	if d.ID.Compare(sent.ID) <= 0 {
		t.Errorf("dead-letter id %s does not sort after its origin %s", d.ID, sent.ID)
	}
	if v := d.ID[6] >> 4; v != 7 {
		t.Errorf("dead-letter id is version %d, want 7", v)
	}
}

func TestReleaseKeepsBudget(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 1})
	send(t, c, "q", 1)
	s := NewSupervisor(c, SupervisorConfig{})

	first := fetchOne(t, c, "q")
	if err := c.Release(t.Context(), first.Lease(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := getJob(t, c, first.ID); got.State != drover.StateScheduled || got.Failures != 0 {
		t.Fatalf("released job = %+v", got)
	}
	clock.Advance(time.Minute)
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	second := fetchOne(t, c, "q")
	if second.Attempt != 2 {
		t.Fatalf("second claim is attempt %d, want 2", second.Attempt)
	}
	if err := c.Complete(t.Context(), first.Lease(), nil); !errors.Is(err, drover.ErrLeaseLost) {
		t.Fatalf("the released attempt settled: %v", err)
	}
	if err := c.Fail(t.Context(), second.Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	if got := getJob(t, c, first.ID); got.State != drover.StateFailed {
		t.Fatalf("one failure with MaxAttempts 1 left the job %s", got.State)
	}
}

func TestExtend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Minute, TimeLimit: 90 * time.Second})
	send(t, c, "q", 1)
	send(t, c, "q", 2)
	jobs := fetch(t, c, "q", 2)
	lost := jobs[1].Lease()
	if err := c.Complete(ctx, lost, nil); err != nil {
		t.Fatal(err)
	}

	clock.Advance(45 * time.Second)
	ext, err := c.Extend(ctx,
		drover.Heartbeat{Lease: jobs[0].Lease(), Progress: json.RawMessage(`{"pct":50}`)},
		drover.Heartbeat{Lease: lost},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !ext[0].Held || ext[0].LeaseLeft != 45*time.Second || ext[0].DeadlineLeft != 45*time.Second {
		t.Errorf("extension capped by the time limit = %+v, want held with 45s left", ext[0])
	}
	if ext[1].Held {
		t.Errorf("a completed job's lease was extended: %+v", ext[1])
	}
	if got := getJob(t, c, jobs[0].ID); string(got.Progress) != `{"pct": 50}` {
		t.Errorf("progress = %s", got.Progress)
	}
}

func TestHeartbeatIsHOTUpdate(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "does not report HOT updates")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	j := fetchOne(t, c, "q")

	// A connection's pending statistics include its earlier transactions, so measure on a
	// fresh one.
	conn, err := pgx.ConnectConfig(ctx, pool(t).Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := c.With(tx).Extend(ctx, drover.Heartbeat{Lease: j.Lease(), Progress: json.RawMessage(`1`)}); err != nil {
		t.Fatal(err)
	}
	var updated, hot int
	err = tx.QueryRow(ctx, `SELECT pg_stat_get_xact_tuples_updated(oid), pg_stat_get_xact_tuples_hot_updated(oid)
		FROM pg_class WHERE oid = ($1 || '.job')::regclass`, c.Schema()).Scan(&updated, &hot)
	if err != nil {
		t.Fatal(err)
	}
	if updated != 1 || hot != 1 {
		t.Fatalf("heartbeat: %d updates, %d HOT; want 1 HOT update", updated, hot)
	}
}

func TestLeaseExpiry(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Minute, RetryDelay: -1})
	send(t, c, "q", 1)
	s := NewSupervisor(c, SupervisorConfig{})
	j := fetchOne(t, c, "q")

	clock.Advance(59 * time.Second)
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := getJob(t, c, j.ID); got.State != drover.StateRunning {
		t.Fatalf("a live lease expired: %s", got.State)
	}
	clock.Advance(time.Second)
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := getJob(t, c, j.ID)
	if got.State != drover.StateAvailable || got.Failures != 1 || string(got.Error) != `{"message": "lease expired"}` {
		t.Fatalf("expired job = %+v", got)
	}
	if err := c.Complete(t.Context(), j.Lease(), nil); !errors.Is(err, drover.ErrLeaseLost) {
		t.Fatalf("the expired attempt settled: %v", err)
	}
}

func TestTimeLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Minute, TimeLimit: 2 * time.Minute})
	send(t, c, "q", 1)
	s := NewSupervisor(c, SupervisorConfig{})
	j := fetchOne(t, c, "q")
	steps := []struct {
		held         bool
		deadlineLeft time.Duration
	}{
		{true, 70 * time.Second},
		{true, 20 * time.Second},
		{false, 0},
	}
	for i, want := range steps {
		clock.Advance(50 * time.Second)
		ext, err := c.Extend(ctx, drover.Heartbeat{Lease: j.Lease()})
		if err != nil {
			t.Fatal(err)
		}
		if ext[0].Held != want.held || ext[0].DeadlineLeft != want.deadlineLeft {
			t.Errorf("heartbeat %d = %+v, want held %v with %v left", i+1, ext[0], want.held, want.deadlineLeft)
		}
		runOnce(t, s)
	}
	got := getJob(t, c, j.ID)
	if got.State != drover.StateScheduled || string(got.Error) != `{"message": "time limit exceeded"}` {
		t.Fatalf("job past its time limit = %+v", got)
	}
}

func TestCancelJobEndsLease(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	j := fetchOne(t, c, "q")
	got, err := c.CancelJob(ctx, j.ID)
	if err != nil || got.State != drover.StateCancelled {
		t.Fatalf("CancelJob = %+v, %v", got, err)
	}
	ext, err := c.Extend(ctx, drover.Heartbeat{Lease: j.Lease()})
	if err != nil || ext[0].Held {
		t.Fatalf("a cancelled job's lease was extended: %+v, %v", ext, err)
	}
	retried, err := c.RetryJob(ctx, j.ID)
	if err != nil || retried.State != drover.StateAvailable {
		t.Fatalf("RetryJob = %+v, %v", retried, err)
	}
}

func TestCompleteJob(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	queued := send(t, c, "q", 1)
	got, err := c.CompleteJob(ctx, queued.ID, json.RawMessage(`{"done":true}`))
	if err != nil || got.State != drover.StateCompleted || string(got.Output) != `{"done": true}` || got.FinishedAt.IsZero() {
		t.Fatalf("CompleteJob on a queued job = %+v, %v", got, err)
	}
	if jobs := fetch(t, c, "q", 10); len(jobs) != 0 {
		t.Fatalf("a completed job was fetched: %+v", jobs)
	}

	send(t, c, "q", 2)
	running := fetchOne(t, c, "q")
	if got, err := c.CompleteJob(ctx, running.ID, nil); err != nil || got.State != drover.StateCompleted {
		t.Fatalf("CompleteJob on a running job = %+v, %v", got, err)
	}
	ext, err := c.Extend(ctx, drover.Heartbeat{Lease: running.Lease()})
	if err != nil || ext[0].Held {
		t.Fatalf("a completed job's lease was extended: %+v, %v", ext, err)
	}
	if err := c.Complete(ctx, running.Lease(), nil); !errors.Is(err, drover.ErrLeaseLost) {
		t.Fatalf("the worker's own settle after CompleteJob = %v, want ErrLeaseLost", err)
	}
	if _, err := c.CompleteJob(ctx, queued.ID, json.RawMessage(`{`)); err == nil {
		t.Fatal("CompleteJob accepted output that is not JSON")
	}

	cancelled := send(t, c, "q", 3)
	if _, err := c.CancelJob(ctx, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := c.CompleteJob(ctx, cancelled.ID, nil); err != nil || got.State != drover.StateCancelled {
		t.Fatalf("CompleteJob changed a finished job: %+v, %v", got, err)
	}
}

func TestFetchOrder(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	var sent []uuid.UUID
	for _, p := range []int{0, 5, 0, 5} {
		clock.Advance(time.Second)
		sent = append(sent, send(t, c, "q", p, drover.Priority(p)).ID)
	}
	// Higher priority first, then oldest first.
	want := []uuid.UUID{sent[1], sent[3], sent[0], sent[2]}
	var got []uuid.UUID
	for _, j := range fetch(t, c, "q", 10) {
		got = append(got, j.ID)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("fetch order %v, want %v", got, want)
	}
}

func TestExtendMatchesAttempt(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	current := fetchOne(t, c, "q").Lease()
	stale := current
	stale.Attempt--
	ext, err := c.Extend(t.Context(), drover.Heartbeat{Lease: stale}, drover.Heartbeat{Lease: current})
	if err != nil {
		t.Fatal(err)
	}
	if ext[0].Held || !ext[1].Held {
		t.Fatalf("extensions = %+v, want only the current attempt held", ext)
	}
}

func TestSettlesRejectInvalidJSON(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	send(t, c, "q", 2)
	good, other := fetchOne(t, c, "q"), fetchOne(t, c, "q")
	bad := json.RawMessage(`{`)
	if _, err := c.Extend(ctx, drover.Heartbeat{Lease: good.Lease()}, drover.Heartbeat{Lease: other.Lease(), Progress: bad}); err == nil {
		t.Error("Extend accepted invalid progress")
	}
	if err := c.Complete(ctx, good.Lease(), bad); err == nil {
		t.Error("Complete accepted invalid output")
	}
	if err := c.Fail(ctx, good.Lease(), drover.Failure{Error: bad}); err == nil {
		t.Error("Fail accepted an invalid error")
	}
	if err := c.Cancel(ctx, good.Lease(), bad); err == nil {
		t.Error("Cancel accepted an invalid reason")
	}
	if got := getJob(t, c, good.ID); got.State != drover.StateRunning {
		t.Fatalf("a rejected settle changed the job to %s", got.State)
	}
}

func TestNoDoubleDeliveryUnderConcurrentFetchers(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	const jobs = 200
	msgs := make([]drover.Message, jobs)
	for i := range msgs {
		msgs[i] = drover.Message{Queue: "q", Data: i}
	}
	if _, err := c.SendMany(t.Context(), msgs...); err != nil {
		t.Fatal(err)
	}
	var (
		mu   sync.Mutex
		seen = map[string]int{}
		wg   sync.WaitGroup
	)
	for range 8 {
		wg.Go(func() {
			for {
				got, err := c.Fetch(t.Context(), "q", 3)
				if err != nil {
					t.Error(err)
					return
				}
				if len(got) == 0 {
					return
				}
				mu.Lock()
				for _, j := range got {
					seen[j.ID.String()]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != jobs {
		t.Fatalf("fetched %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("job %s fetched %d times", id, n)
		}
	}
}

// Two fetchers on a one-at-a-time queue, the second starting while the first's claim is
// uncommitted: the second must see the first's claim and take nothing.
func TestMaxRunningInterleaved(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "does not report lock waits in pg_stat_activity")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunning: 1})
	send(t, c, "q", 1)
	send(t, c, "q", 2)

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
	select {
	case jobs := <-second:
		t.Fatalf("second fetcher did not wait for the first; took %d jobs", len(jobs))
	default:
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if jobs := <-second; len(jobs) != 0 {
		t.Fatalf("second fetcher took %d jobs while one ran", len(jobs))
	}
}

func TestMaxRunningUnderConcurrentFetchers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunning: 2})
	for i := range 10 {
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
	if total != 2 {
		t.Fatalf("%d jobs running, want 2", total)
	}
}

func TestFetchUnknownQueue(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	if _, err := c.Fetch(t.Context(), "nope", 1); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Fatalf("err = %v, want ErrQueueNotFound", err)
	}
}

// A job can outlive its queue, as one claimed while DeleteQueue ran; its worker's Fail, or
// the supervisor once its lease runs out, must still end it, as the other settles do.
func TestFailOutlivesItsQueue(t *testing.T) {
	t.Parallel()
	for _, expire := range []bool{false, true} {
		t.Run(map[bool]string{false: "fail", true: "expire"}[expire], func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, clock := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{MaxAttempts: 5})
			sent := send(t, c, "q", 1)
			jobs, err := c.Fetch(ctx, "q", 1)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("fetched %d jobs, err %v", len(jobs), err)
			}
			if _, err := pool(t).Exec(ctx, "DELETE FROM "+c.Schema()+".queue WHERE name = 'q'"); err != nil {
				t.Fatal(err)
			}
			if expire {
				clock.Advance(24 * time.Hour)
				runOnce(t, NewSupervisor(c, SupervisorConfig{}))
			} else if err := c.Fail(ctx, jobs[0].Lease(), drover.Failure{}); err != nil {
				t.Fatalf("fail: %v", err)
			}
			j, err := c.GetJob(ctx, sent.ID)
			if err != nil || j.State != drover.StateFailed {
				t.Fatalf("job %+v, err %v; want failed for good", j, err)
			}
		})
	}
}

// A fetch whose clock was read before the job it finds became due, as by a worker held up
// between reading it and claiming, leaves the job: its lease would have run out already.
func TestAFetchLeavesWhatIsntDueByItsClock(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  QueueConfig
		opts []drover.SendOption
	}{
		{"in order", QueueConfig{Lease: time.Minute}, nil},
		{"by group", QueueConfig{Lease: time.Minute, MaxRunningPerGroup: 1}, []drover.SendOption{drover.Group("g")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, clock := newClient(t, Config{})
			declare(t, c, "q", tc.cfg)
			read := clock.Now()
			behind, _ := newClient(t, Config{Schema: c.Schema(), Now: func() time.Time { return read }})
			clock.Advance(time.Minute)
			sent := send(t, c, "q", map[string]int{"n": 1}, tc.opts...)
			if j := getJob(t, c, sent.ID); j.State != drover.StateAvailable {
				t.Fatalf("sent %+v, want it available", j)
			}
			if jobs := fetch(t, behind, "q", 10); len(jobs) != 0 {
				t.Fatalf("a fetch a minute behind took %+v, its lease out at %v", jobs[0], jobs[0].LeaseExpiresAt)
			}
			jobs := fetch(t, c, "q", 10)
			if len(jobs) != 1 || !jobs[0].LeaseExpiresAt.Equal(clock.Now().Add(time.Minute)) {
				t.Fatalf("fetched %+v once due, want it with a minute's lease", jobs)
			}
		})
	}
}
