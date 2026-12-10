package drover

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"
)

func complete(t testing.TB, c *Client, j *RawJob) {
	t.Helper()
	if err := c.Complete(t.Context(), j.Lease(), nil); err != nil {
		t.Fatal(err)
	}
}

func wantState(t testing.TB, c *Client, id uuid.UUID, want State) *RawJob {
	t.Helper()
	j := getJob(t, c, id)
	if j.State != want {
		t.Fatalf("job %s is %s, want %s (error %s)", id, j.State, want, j.Error)
	}
	return j
}

func TestDependsOnWaitsForEveryJob(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "parts", QueueConfig{})
	declare(t, c, "report", QueueConfig{})
	a := send(t, c, "parts", "a").ID
	b := send(t, c, "parts", "b").ID
	child := send(t, c, "report", "r", DependsOn(a, b, a)).ID

	j := wantState(t, c, child, StatePending)
	if !slices.Equal(j.DependsOn, []uuid.UUID{a, b}) {
		t.Fatalf("DependsOn = %v, want [%s %s]", j.DependsOn, a, b)
	}
	if jobs := fetch(t, c, "report", 1); len(jobs) != 0 {
		t.Fatal("a pending job was fetched")
	}
	page, err := c.ListJobs(t.Context(), "report", StatePending, ListOptions{})
	if err != nil || len(page.Jobs) != 1 || page.Jobs[0].ID != child {
		t.Fatalf("ListJobs(pending) = %v, %v", page, err)
	}

	for i, j := range fetch(t, c, "parts", 2) {
		complete(t, c, j)
		if i == 0 {
			wantState(t, c, child, StatePending)
		}
	}
	wantState(t, c, child, StateAvailable)
	fetchOne(t, c, "report")
}

func TestDependsOnKeepsRunTime(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	a := send(t, c, "q", "a").ID
	child := send(t, c, "q", "child", DependsOn(a), After(time.Hour)).ID
	complete(t, c, fetchOne(t, c, "q"))
	wantState(t, c, child, StateScheduled)

	clock.Advance(2 * time.Hour)
	late := send(t, c, "q", "late", After(time.Minute)).ID
	again := send(t, c, "q", "again", DependsOn(late), After(time.Minute)).ID
	clock.Advance(time.Hour)
	runOnce(t, NewSupervisor(c, SupervisorConfig{}))
	complete(t, c, fetchOne(t, c, "q"))
	complete(t, c, fetchOne(t, c, "q"))
	wantState(t, c, again, StateAvailable)
}

func TestDependsOnCascades(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "later", QueueConfig{})
	a := send(t, c, "q", "a", MaxAttempts(1)).ID
	b := send(t, c, "later", "b", DependsOn(a)).ID
	grandchild := send(t, c, "later", "c", DependsOn(b)).ID
	report := send(t, c, "later", "report", AfterFinished(a, b)).ID

	if err := c.Fail(t.Context(), fetchOne(t, c, "q").Lease(), Failure{Error: ErrorJSON(errors.New("boom"))}); err != nil {
		t.Fatal(err)
	}
	if j := wantState(t, c, b, StateCancelled); !strings.Contains(string(j.Error), a.String()) {
		t.Errorf("b's error %s does not name %s", j.Error, a)
	}
	if j := wantState(t, c, grandchild, StateCancelled); !strings.Contains(string(j.Error), b.String()) {
		t.Errorf("grandchild's error %s does not name %s", j.Error, b)
	}
	wantState(t, c, report, StateAvailable)
}

func TestDependsOnRetriedFailureKeepsWaiting(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RetryDelay: -1})
	a := send(t, c, "q", "a", MaxAttempts(2)).ID
	child := send(t, c, "q", "child", DependsOn(a)).ID
	if err := c.Fail(t.Context(), fetchOne(t, c, "q").Lease(), Failure{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child, StatePending)
	complete(t, c, fetchOne(t, c, "q"))
	wantState(t, c, child, StateAvailable)
}

func TestDependsOnEveryEnding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Minute})
	declare(t, c, "gone", QueueConfig{})
	declare(t, c, "waiting", QueueConfig{})

	settled := send(t, c, "q", "cancel by lease").ID
	child1 := send(t, c, "waiting", 1, DependsOn(settled)).ID
	if err := c.Cancel(ctx, fetchOne(t, c, "q").Lease(), nil); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child1, StateCancelled)

	expired := send(t, c, "q", "expire", MaxAttempts(1)).ID
	child2 := send(t, c, "waiting", 2, DependsOn(expired)).ID
	fetchOne(t, c, "q")
	clock.Advance(2 * time.Minute)
	runOnce(t, NewSupervisor(c, SupervisorConfig{}))
	wantState(t, c, child2, StateCancelled)

	queued := send(t, c, "q", "cancel by id").ID
	child3 := send(t, c, "waiting", 3, DependsOn(queued)).ID
	if _, err := c.CancelJob(ctx, queued); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child3, StateCancelled)

	deleted := send(t, c, "gone", "deleted").ID
	child4 := send(t, c, "waiting", 4, DependsOn(deleted)).ID
	if err := c.DeleteQueue(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child4, StateCancelled)

	parent := send(t, c, "q", "parent").ID
	child5 := send(t, c, "waiting", 5, DependsOn(parent)).ID
	if _, err := c.CancelJob(ctx, child5); err != nil {
		t.Fatal(err)
	}
	complete(t, c, fetchOne(t, c, "q"))
	wantState(t, c, child5, StateCancelled)
	if j, err := c.RetryJob(ctx, child5); err != nil || j.State != StateAvailable {
		t.Fatalf("RetryJob of a cancelled dependent: %v, %v", j, err)
	}
}

func TestDependsOnFinishedJob(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	done := send(t, c, "q", "done").ID
	complete(t, c, fetchOne(t, c, "q"))
	failed := send(t, c, "q", "failed").ID
	if _, err := c.CancelJob(t.Context(), failed); err != nil {
		t.Fatal(err)
	}

	wantState(t, c, send(t, c, "q", 1, DependsOn(done)).ID, StateAvailable)
	if j := wantState(t, c, send(t, c, "q", 2, DependsOn(done, failed)).ID, StateCancelled); !strings.Contains(string(j.Error), failed.String()) {
		t.Errorf("error %s does not name %s", j.Error, failed)
	}
	wantState(t, c, send(t, c, "q", 3, AfterFinished(done, failed)).ID, StateAvailable)
}

func TestDependsOnCompletedByID(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	parent := send(t, c, "q", "parent").ID
	child := send(t, c, "q", "child", DependsOn(parent)).ID
	grandchild := send(t, c, "q", "grandchild", DependsOn(child)).ID
	if _, err := c.CompleteJob(t.Context(), parent, nil); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child, StateAvailable)
	// A waiting job completed by hand stops waiting, and releases its own dependents.
	if _, err := c.CompleteJob(t.Context(), grandchild, nil); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, grandchild, StateCompleted)
}

// A drover that does not know dependencies, running beside this one during a deploy,
// settles a job without releasing what waits for it; the supervisor releases those.
func TestSupervisorReleasesStrandedDependents(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	done := send(t, c, "q", "done").ID
	failed := send(t, c, "q", "failed").ID
	gone := send(t, c, "q", "gone").ID
	waitsDone := send(t, c, "q", 1, DependsOn(done)).ID
	waitsFailed := send(t, c, "q", 2, DependsOn(failed)).ID
	waitsGone := send(t, c, "q", 3, AfterFinished(gone)).ID
	set := func(q string, id uuid.UUID) {
		t.Helper()
		if _, err := pool(t).Exec(t.Context(), q, id); err != nil {
			t.Fatal(err)
		}
	}
	set("UPDATE "+c.Schema()+".job SET state = 'completed', finished_at = now() WHERE id = $1", done)
	set("UPDATE "+c.Schema()+".job SET state = 'failed', finished_at = now() WHERE id = $1", failed)
	set("DELETE FROM "+c.Schema()+".job WHERE id = $1", gone)
	wantState(t, c, waitsDone, StatePending)
	if err := NewSupervisor(c, SupervisorConfig{}).RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, waitsDone, StateAvailable)
	wantState(t, c, waitsFailed, StateCancelled)
	wantState(t, c, waitsGone, StateAvailable)
}

func TestDependsOnMissingJob(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	missing := uuid.NewV7()
	_, err := c.SendMany(t.Context(),
		Message{Queue: "q", Data: "fine"},
		Message{Queue: "q", Data: "orphan", Options: []SendOption{DependsOn(missing)}},
	)
	if !errors.Is(err, ErrJobNotFound) || !strings.Contains(err.Error(), missing.String()) {
		t.Fatalf("err = %v, want ErrJobNotFound naming %s", err, missing)
	}
	if d, err := c.Depth(t.Context(), "q"); err != nil || d.Available != 0 {
		t.Fatalf("a batch with a missing dependency sent jobs: %+v, %v", d, err)
	}
}

func TestSendManyDependencies(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "after", QueueConfig{})
	a, b := uuid.NewV7(), uuid.NewV7()
	sent, err := c.SendMany(ctx,
		Message{Queue: "after", Data: "fan-in", Options: []SendOption{DependsOn(a, b)}},
		Message{Queue: "q", Data: "a", Options: []SendOption{ID(a)}},
		Message{Queue: "q", Data: "b", Options: []SendOption{ID(b), DependsOn(a)}},
	)
	if err != nil {
		t.Fatal(err)
	}
	fanIn := sent[0].ID
	wantState(t, c, fanIn, StatePending)
	wantState(t, c, b, StatePending)
	complete(t, c, fetchOne(t, c, "q"))
	wantState(t, c, fanIn, StatePending)
	complete(t, c, fetchOne(t, c, "q"))
	wantState(t, c, fanIn, StateAvailable)

	x, y := uuid.NewV7(), uuid.NewV7()
	for name, msgs := range map[string][]Message{
		"cycle": {
			{Queue: "q", Data: 1, Options: []SendOption{ID(x), DependsOn(y)}},
			{Queue: "q", Data: 2, Options: []SendOption{ID(y), DependsOn(x)}},
		},
		"self": {{Queue: "q", Data: 1, Options: []SendOption{ID(x), DependsOn(x)}}},
		"keyed parent": {
			{Queue: "q", Data: 1, Options: []SendOption{ID(x), UniqueWhileQueued("k")}},
			{Queue: "q", Data: 2, Options: []SendOption{DependsOn(x)}},
		},
		"keyed child": {{Queue: "q", Data: 1, Options: []SendOption{DependsOn(a), UniqueWhileQueued("k")}}},
		"id twice":    {{Queue: "q", Data: 1, Options: []SendOption{ID(x)}}, {Queue: "q", Data: 2, Options: []SendOption{ID(x)}}},
		"debounce":    {{Queue: "q", Data: 1, Options: []SendOption{Debounce("k")}}},
	} {
		if _, err := c.SendMany(ctx, msgs...); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
	if _, err := c.Send(ctx, "q", 1, DependsOn(a), Debounce("k")); !errors.Is(err, ErrInvalid) {
		t.Errorf("Debounce with DependsOn: err = %v, want ErrInvalid", err)
	}
}

func TestDependsOnParentsFinishingTogether(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "after", QueueConfig{})
	var parents []uuid.UUID
	for i := range 16 {
		parents = append(parents, send(t, c, "q", i).ID)
	}
	child := send(t, c, "after", "child", DependsOn(parents...)).ID
	var wg sync.WaitGroup
	for _, j := range fetch(t, c, "q", 16) {
		wg.Go(func() {
			if err := c.Complete(context.WithoutCancel(t.Context()), j.Lease(), nil); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	wantState(t, c, child, StateAvailable)
}

// The send of a dependent holds its parent's lock until it commits, and a settle of the
// parent must then see the dependent.
func TestDependentSentWhileParentSettles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "after", QueueConfig{})
	send(t, c, "q", "parent")
	parent := fetchOne(t, c, "q")

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	child, err := c.With(tx).Send(ctx, "after", "child", DependsOn(parent.ID))
	if err != nil {
		t.Fatal(err)
	}
	settled := make(chan error, 1)
	go func() { settled <- c.Complete(context.WithoutCancel(ctx), parent.Lease(), nil) }()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-settled; err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child.ID, StateAvailable)
}

// A dependent sent while its parent's settle is uncommitted waits for that settle, then
// sees how the parent ended; if the settle rolls back, it sees the parent still running.
func TestParentSettlesWhileDependentSends(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{true, false} {
		t.Run(map[bool]string{true: "commit", false: "rollback"}[commit], func(t *testing.T) {
			parentSettlesWhileDependentSends(t, commit)
		})
	}
}

func parentSettlesWhileDependentSends(t *testing.T, commit bool) {
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "after", QueueConfig{})
	send(t, c, "q", "parent")
	parent := fetchOne(t, c, "q")

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := c.With(tx).Complete(ctx, parent.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	type result struct {
		sent Sent
		err  error
	}
	sent := make(chan result, 1)
	go func() {
		s, err := c.Send(context.WithoutCancel(ctx), "after", "child", DependsOn(parent.ID))
		sent <- result{s, err}
	}()
	awaitLockWait(t, c)
	end := tx.Rollback
	if commit {
		end = tx.Commit
	}
	if err := end(ctx); err != nil {
		t.Fatal(err)
	}
	r := <-sent
	if r.err != nil {
		t.Fatal(r.err)
	}
	if commit {
		wantState(t, c, r.sent.ID, StateAvailable)
		return
	}
	wantState(t, c, r.sent.ID, StatePending)
	complete(t, c, parent)
	wantState(t, c, r.sent.ID, StateAvailable)
}

func TestMigrateUpgradesVersionOne(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := pool(t)
	c, _ := newClient(t, Config{})
	if _, err := p.Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	steps, err := c.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, steps[0].SQL); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, "INSERT INTO "+c.Schema()+".queue (name, max_attempts, retry_delay, retry_backoff, lease, created_at, updated_at) "+
		"VALUES ('q', 5, '1s', true, '1m', now(), now())"); err != nil {
		t.Fatal(err)
	}
	old := uuid.NewV7()
	if _, err := p.Exec(ctx, "INSERT INTO "+c.Schema()+".job (id, queue, state, priority, data, run_at, created_at) "+
		"VALUES ($1, 'q', 'available', 0, '{}', now(), now())", old); err != nil {
		t.Fatal(err)
	}

	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	child := send(t, c, "q", "child", DependsOn(old)).ID
	j := fetchOne(t, c, "q")
	if j.ID != old {
		t.Fatalf("fetched %s, want the job from before the upgrade", j.ID)
	}
	complete(t, c, j)
	wantState(t, c, child, StateAvailable)

	var version int
	if err := p.QueryRow(ctx, "SELECT max(version) FROM "+c.Schema()+".migration").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != len(steps) {
		t.Fatalf("schema at version %d, want %d", version, len(steps))
	}
}
