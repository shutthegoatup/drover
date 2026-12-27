package droverpg

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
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
		send(t, c, "q", "pending", drover.DependsOn(parent)).ID,
		send(t, c, "q", "scheduled", drover.After(time.Hour)).ID,
	}
	for i := range 5 {
		unfinished = append(unfinished, send(t, c, "q", i, drover.Priority(i%2)).ID)
	}
	running := fetchOne(t, c, "q")
	child := send(t, c, "waiting", "child", drover.DependsOn(unfinished[2])).ID
	report := send(t, c, "waiting", "report", drover.AfterFinished(unfinished[2])).ID

	n, err := c.CancelJobs(ctx, JobFilter{Queue: "q"})
	if err != nil || n != len(unfinished) {
		t.Fatalf("CancelJobs = %d, %v; want %d", n, err, len(unfinished))
	}
	for _, id := range unfinished {
		wantState(t, c, id, drover.StateCancelled)
	}
	wantState(t, c, done, drover.StateCompleted)
	wantState(t, c, parent, drover.StateAvailable)
	wantState(t, c, child, drover.StateCancelled)
	wantState(t, c, report, drover.StateAvailable)

	ext, err := c.Extend(ctx, drover.Heartbeat{Lease: running.Lease()})
	if err != nil || ext[0].Held {
		t.Fatalf("a cancelled job's lease was extended: %+v, %v", ext, err)
	}
	if err := c.Complete(ctx, running.Lease(), nil); !errors.Is(err, drover.ErrLeaseLost) {
		t.Fatalf("the worker's settle after CancelJobs = %v, want ErrLeaseLost", err)
	}
	if got, err := c.Attempts(ctx, running.ID); err != nil || len(got) != 1 || got[0].Outcome != drover.OutcomeCancelled {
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
	old := send(t, c, "q", 1, drover.UniqueWhileQueued("k")).ID
	unkeyed := send(t, c, "q", 2).ID
	scheduled := send(t, c, "q", 3, drover.UniqueFor("k", time.Minute), drover.After(time.Hour)).ID
	cutoff := clock.Now().Add(time.Second)
	clock.Advance(time.Minute)
	recent := send(t, c, "q", 4, drover.UniqueFor("k", time.Minute)).ID

	cancel := func(f JobFilter, want int) {
		t.Helper()
		if n, err := c.CancelJobs(ctx, f); err != nil || n != want {
			t.Fatalf("CancelJobs(%+v) = %d, %v; want %d", f, n, err, want)
		}
	}
	cancel(JobFilter{Queue: "q", States: []drover.State{drover.StateAvailable}, Key: "k", CreatedBefore: cutoff}, 1)
	wantState(t, c, old, drover.StateCancelled)
	wantState(t, c, unkeyed, drover.StateAvailable)
	wantState(t, c, scheduled, drover.StateScheduled)
	wantState(t, c, recent, drover.StateAvailable)

	cancel(JobFilter{Queue: "q", Key: "k"}, 2)
	wantState(t, c, scheduled, drover.StateCancelled)
	wantState(t, c, recent, drover.StateCancelled)
	wantState(t, c, unkeyed, drover.StateAvailable)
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
		{"cancel without a queue", c.CancelJobs, JobFilter{}, drover.ErrInvalid},
		{"retry without a queue", c.RetryJobs, JobFilter{}, drover.ErrInvalid},
		{"cancel in a missing queue", c.CancelJobs, JobFilter{Queue: "missing"}, drover.ErrQueueNotFound},
		{"retry in a missing queue", c.RetryJobs, JobFilter{Queue: "missing"}, drover.ErrQueueNotFound},
		{"cancel failed jobs", c.CancelJobs, JobFilter{Queue: "q", States: []drover.State{drover.StateFailed}}, drover.ErrInvalid},
		{"retry available jobs", c.RetryJobs, JobFilter{Queue: "q", States: []drover.State{drover.StateAvailable}}, drover.ErrInvalid},
		{"an unknown state", c.CancelJobs, JobFilter{Queue: "q", States: []drover.State{"lost"}}, drover.ErrInvalid},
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
		if err := c.Fail(ctx, fetchOne(t, c, "q").Lease(), drover.Failure{}); err != nil {
			t.Fatal(err)
		}
	}
	cancelled := send(t, c, "q", "cancelled").ID
	if _, err := c.CancelJob(ctx, cancelled); err != nil {
		t.Fatal(err)
	}
	done := send(t, c, "q", "done").ID
	complete(t, c, fetchOne(t, c, "q"))

	if n, err := c.RetryJobs(ctx, JobFilter{Queue: "q", States: []drover.State{drover.StateFailed}}); err != nil || n != len(failed) {
		t.Fatalf("RetryJobs of failed jobs = %d, %v; want %d", n, err, len(failed))
	}
	for _, id := range failed {
		if j := wantState(t, c, id, drover.StateAvailable); j.MaxAttempts != 2 || !j.FinishedAt.IsZero() {
			t.Fatalf("retried job = %+v", j)
		}
	}
	wantState(t, c, cancelled, drover.StateCancelled)
	if n, err := c.RetryJobs(ctx, JobFilter{Queue: "q"}); err != nil || n != 1 {
		t.Fatalf("RetryJobs = %d, %v; want the cancelled job", n, err)
	}
	if j := wantState(t, c, cancelled, drover.StateAvailable); j.MaxAttempts != 0 {
		t.Fatalf("a retried job whose budget was not spent has MaxAttempts %d, want the queue's", j.MaxAttempts)
	}
	wantState(t, c, done, drover.StateCompleted)
}

// A job that could not take back its key is left cancelled, as RetryJob leaves it, and the
// rest of its page is retried; in the caller's transaction too, which goes on.
func TestRetryJobsSkipsTakenKeys(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	cancelled := func(opts ...drover.SendOption) uuid.UUID {
		t.Helper()
		id := send(t, c, "q", 1, opts...).ID
		if _, err := c.CancelJob(ctx, id); err != nil {
			t.Fatal(err)
		}
		clock.Advance(time.Second)
		return id
	}
	first := cancelled(drover.UniqueFor("k", time.Hour))
	second := cancelled(drover.UniqueFor("k", time.Hour))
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
	wantState(t, c, first, drover.StateAvailable)
	wantState(t, c, second, drover.StateCancelled)
	wantState(t, c, plain, drover.StateAvailable)
	if _, err := c.RetryJob(ctx, second); !errors.Is(err, drover.ErrDuplicate) {
		t.Fatalf("RetryJob of the job left cancelled: err = %v, want ErrDuplicate", err)
	}
}
