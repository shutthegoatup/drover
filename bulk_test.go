package drover

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"
)

func TestCancelJobs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	c.bulkPage = 2
	declare(t, c, "q", QueueConfig{History: true})
	declare(t, c, "other", QueueConfig{})
	declare(t, c, "waiting", QueueConfig{})

	done := send(t, c, "q", "done").ID
	complete(t, c, fetchOne(t, c, "q"))
	parent := send(t, c, "other", "parent").ID
	unfinished := []uuid.UUID{
		send(t, c, "q", "pending", DependsOn(parent)).ID,
		send(t, c, "q", "scheduled", After(time.Hour)).ID,
	}
	for i := range 5 {
		unfinished = append(unfinished, send(t, c, "q", i, Priority(i%2)).ID)
	}
	running := fetchOne(t, c, "q")
	child := send(t, c, "waiting", "child", DependsOn(unfinished[2])).ID
	report := send(t, c, "waiting", "report", AfterFinished(unfinished[2])).ID

	n, err := c.CancelJobs(ctx, JobFilter{Queue: "q"})
	if err != nil || n != len(unfinished) {
		t.Fatalf("CancelJobs = %d, %v; want %d", n, err, len(unfinished))
	}
	for _, id := range unfinished {
		wantState(t, c, id, StateCancelled)
	}
	wantState(t, c, done, StateCompleted)
	wantState(t, c, parent, StateAvailable)
	wantState(t, c, child, StateCancelled)
	wantState(t, c, report, StateAvailable)

	ext, err := c.Extend(ctx, Heartbeat{Lease: running.Lease()})
	if err != nil || ext[0].Held {
		t.Fatalf("a cancelled job's lease was extended: %+v, %v", ext, err)
	}
	if err := c.Complete(ctx, running.Lease(), nil); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("the worker's settle after CancelJobs = %v, want ErrLeaseLost", err)
	}
	if got, err := c.Attempts(ctx, running.ID); err != nil || len(got) != 1 || got[0].Outcome != OutcomeCancelled {
		t.Fatalf("the running job's attempts = %+v, %v; want one cancelled", got, err)
	}
	if n, err := c.CancelJobs(ctx, JobFilter{Queue: "q"}); err != nil || n != 0 {
		t.Fatalf("CancelJobs again = %d, %v; want 0", n, err)
	}
}

func TestCancelJobsFilter(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	old := send(t, c, "q", 1, UniqueWhileQueued("k")).ID
	unkeyed := send(t, c, "q", 2).ID
	scheduled := send(t, c, "q", 3, UniqueFor("k", time.Minute), After(time.Hour)).ID
	cutoff := clock.Now().Add(time.Second)
	clock.Advance(time.Minute)
	recent := send(t, c, "q", 4, UniqueFor("k", time.Minute)).ID

	cancel := func(f JobFilter, want int) {
		t.Helper()
		if n, err := c.CancelJobs(ctx, f); err != nil || n != want {
			t.Fatalf("CancelJobs(%+v) = %d, %v; want %d", f, n, err, want)
		}
	}
	cancel(JobFilter{Queue: "q", States: []State{StateAvailable}, Key: "k", CreatedBefore: cutoff}, 1)
	wantState(t, c, old, StateCancelled)
	wantState(t, c, unkeyed, StateAvailable)
	wantState(t, c, scheduled, StateScheduled)
	wantState(t, c, recent, StateAvailable)

	cancel(JobFilter{Queue: "q", Key: "k"}, 2)
	wantState(t, c, scheduled, StateCancelled)
	wantState(t, c, recent, StateCancelled)
	wantState(t, c, unkeyed, StateAvailable)
}

func TestBulkFilterTags(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	c.bulkPage = 2
	declare(t, c, "q", QueueConfig{})
	both := send(t, c, "q", 1, Tags("a", "b")).ID
	onlyA := send(t, c, "q", 2, Tags("a")).ID
	untagged := send(t, c, "q", 3).ID
	scheduled := send(t, c, "q", 4, Tags("b", "a"), After(time.Hour)).ID

	if n, err := c.CancelJobs(ctx, JobFilter{Queue: "q", Tags: []string{"b", "a"}}); err != nil || n != 2 {
		t.Fatalf("CancelJobs tagged a and b = %d, %v; want 2", n, err)
	}
	wantState(t, c, both, StateCancelled)
	wantState(t, c, scheduled, StateCancelled)
	wantState(t, c, onlyA, StateAvailable)
	wantState(t, c, untagged, StateAvailable)

	if n, err := c.RetryJobs(ctx, JobFilter{Queue: "q", Tags: []string{"c"}}); err != nil || n != 0 {
		t.Fatalf("RetryJobs tagged c = %d, %v; want none", n, err)
	}
	if n, err := c.RetryJobs(ctx, JobFilter{Queue: "q", Tags: []string{"b"}}); err != nil || n != 2 {
		t.Fatalf("RetryJobs tagged b = %d, %v; want 2", n, err)
	}
	if j := wantState(t, c, both, StateAvailable); !slices.Equal(j.Tags, []string{"a", "b"}) {
		t.Errorf("retried job has tags %q", j.Tags)
	}
}

func TestBulkRejects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	tests := []struct {
		name string
		op   func(context.Context, JobFilter) (int, error)
		f    JobFilter
		is   error
	}{
		{"cancel without a queue", c.CancelJobs, JobFilter{}, ErrInvalid},
		{"retry without a queue", c.RetryJobs, JobFilter{}, ErrInvalid},
		{"cancel in a missing queue", c.CancelJobs, JobFilter{Queue: "missing"}, ErrQueueNotFound},
		{"retry in a missing queue", c.RetryJobs, JobFilter{Queue: "missing"}, ErrQueueNotFound},
		{"cancel failed jobs", c.CancelJobs, JobFilter{Queue: "q", States: []State{StateFailed}}, ErrInvalid},
		{"retry available jobs", c.RetryJobs, JobFilter{Queue: "q", States: []State{StateAvailable}}, ErrInvalid},
		{"an unknown state", c.CancelJobs, JobFilter{Queue: "q", States: []State{"lost"}}, ErrInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if n, err := tt.op(ctx, tt.f); n != 0 || !errors.Is(err, tt.is) {
				t.Errorf("= %d, %v; want %v", n, err, tt.is)
			}
		})
	}
}

func TestRetryJobs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	c.bulkPage = 2
	declare(t, c, "q", QueueConfig{MaxAttempts: 1})
	var failed []uuid.UUID
	for i := range 3 {
		failed = append(failed, send(t, c, "q", i).ID)
		if err := c.Fail(ctx, fetchOne(t, c, "q").Lease(), Failure{}); err != nil {
			t.Fatal(err)
		}
	}
	cancelled := send(t, c, "q", "cancelled").ID
	if _, err := c.CancelJob(ctx, cancelled); err != nil {
		t.Fatal(err)
	}
	done := send(t, c, "q", "done").ID
	complete(t, c, fetchOne(t, c, "q"))

	if n, err := c.RetryJobs(ctx, JobFilter{Queue: "q", States: []State{StateFailed}}); err != nil || n != len(failed) {
		t.Fatalf("RetryJobs of failed jobs = %d, %v; want %d", n, err, len(failed))
	}
	for _, id := range failed {
		if j := wantState(t, c, id, StateAvailable); j.MaxAttempts != 2 || !j.FinishedAt.IsZero() {
			t.Fatalf("retried job = %+v", j)
		}
	}
	wantState(t, c, cancelled, StateCancelled)
	if n, err := c.RetryJobs(ctx, JobFilter{Queue: "q"}); err != nil || n != 1 {
		t.Fatalf("RetryJobs = %d, %v; want the cancelled job", n, err)
	}
	if j := wantState(t, c, cancelled, StateAvailable); j.MaxAttempts != 0 {
		t.Fatalf("a retried job whose budget was not spent has MaxAttempts %d, want the queue's", j.MaxAttempts)
	}
	wantState(t, c, done, StateCompleted)
}

// A job that could not take back its key is left cancelled, as RetryJob leaves it, and the
// rest of its page is retried; in the caller's transaction too, which goes on.
func TestRetryJobsSkipsTakenKeys(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	cancelled := func(opts ...SendOption) uuid.UUID {
		t.Helper()
		id := send(t, c, "q", 1, opts...).ID
		if _, err := c.CancelJob(ctx, id); err != nil {
			t.Fatal(err)
		}
		clock.Advance(time.Second)
		return id
	}
	first := cancelled(UniqueFor("k", time.Hour))
	second := cancelled(UniqueFor("k", time.Hour))
	plain := cancelled()

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if n, err := c.With(tx).RetryJobs(ctx, JobFilter{Queue: "q"}); err != nil || n != 2 {
		t.Fatalf("RetryJobs = %d, %v; want 2", n, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, first, StateAvailable)
	wantState(t, c, second, StateCancelled)
	wantState(t, c, plain, StateAvailable)
	if _, err := c.RetryJob(ctx, second); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("RetryJob of the job left cancelled: err = %v, want ErrDuplicate", err)
	}
}
