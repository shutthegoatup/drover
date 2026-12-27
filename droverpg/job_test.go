package droverpg

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

func listAll(t *testing.T, c *Client, queue string, state drover.State, limit int) []uuid.UUID {
	t.Helper()
	var ids []uuid.UUID
	after := ""
	for {
		page, err := c.ListJobs(t.Context(), queue, state, ListOptions{Limit: limit, After: after})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range page.Jobs {
			if j.State != state {
				t.Fatalf("listing %s returned a %s job", state, j.State)
			}
			ids = append(ids, j.ID)
		}
		if page.Next == "" {
			return ids
		}
		after = page.Next
	}
}

func TestListJobs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "other", QueueConfig{})
	send(t, c, "other", 0)

	// Ties on priority and time, so pages must break them by id.
	var available []*drover.RawJob
	for i := range 6 {
		j := getJob(t, c, send(t, c, "q", i, drover.Priority(i%2)).ID)
		available = append(available, j)
		if i%3 == 2 {
			clock.Advance(time.Second)
		}
	}
	slices.SortFunc(available, func(a, b *drover.RawJob) int {
		if a.Priority != b.Priority {
			return b.Priority - a.Priority
		}
		if c := a.RunAt.Compare(b.RunAt); c != 0 {
			return c
		}
		return a.ID.Compare(b.ID)
	})
	var scheduled []uuid.UUID
	for i := range 3 {
		scheduled = append(scheduled, send(t, c, "q", i, drover.After(time.Duration(3-i)*time.Minute)).ID)
	}
	slices.Reverse(scheduled)

	want := make([]uuid.UUID, len(available))
	for i, j := range available {
		want[i] = j.ID
	}
	for _, limit := range []int{1, 2, 3, 6, 7} {
		if got := listAll(t, c, "q", drover.StateAvailable, limit); !slices.Equal(got, want) {
			t.Errorf("available, %d a page:\n got %v\nwant %v", limit, got, want)
		}
	}
	if got := listAll(t, c, "q", drover.StateScheduled, 2); !slices.Equal(got, scheduled) {
		t.Errorf("scheduled:\n got %v\nwant %v", got, scheduled)
	}

	running := fetch(t, c, "q", 4)
	var runningIDs []uuid.UUID
	for _, j := range running {
		runningIDs = append(runningIDs, j.ID)
	}
	slices.SortFunc(runningIDs, uuid.UUID.Compare)
	if got := listAll(t, c, "q", drover.StateRunning, 3); !slices.Equal(got, runningIDs) {
		t.Errorf("running:\n got %v\nwant %v", got, runningIDs)
	}

	var completed []uuid.UUID
	for _, j := range slices.Backward(running) {
		clock.Advance(time.Second)
		if err := c.Complete(ctx, j.Lease(), nil); err != nil {
			t.Fatal(err)
		}
		completed = append(completed, j.ID)
	}
	if got := listAll(t, c, "q", drover.StateCompleted, 3); !slices.Equal(got, completed) {
		t.Errorf("completed:\n got %v\nwant %v", got, completed)
	}
	if got := listAll(t, c, "q", drover.StateFailed, 3); len(got) != 0 {
		t.Errorf("failed: %v", got)
	}
}

func TestListJobsRejects(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	for _, tt := range []struct {
		state drover.State
		opts  ListOptions
	}{
		{drover.StateAvailable, ListOptions{After: "not a cursor"}},
		{drover.StateAvailable, ListOptions{Limit: -1}},
		{"lost", ListOptions{}},
	} {
		t.Run(string(tt.state), func(t *testing.T) {
			if _, err := c.ListJobs(t.Context(), "q", tt.state, tt.opts); err == nil {
				t.Errorf("ListJobs(%s, %+v) succeeded", tt.state, tt.opts)
			}
		})
	}
}

func TestDepth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{DepthCap: 3})
	declare(t, c, "q", QueueConfig{})
	for i := range 5 {
		send(t, c, "q", i)
	}
	send(t, c, "q", 5, drover.After(time.Minute))
	fetch(t, c, "q", 1)
	d, err := c.Depth(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if d != (drover.Depth{Available: 3, Running: 1}) {
		t.Fatalf("depth = %+v, want 3 available (capped) and 1 running", d)
	}
	if _, err := c.Depth(ctx, "missing"); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Fatalf("depth of a missing queue: err = %v", err)
	}
}

func TestReleaseNowIsReady(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	j := fetchOne(t, c, "q")
	if err := c.Release(t.Context(), j.Lease(), 0); err != nil {
		t.Fatal(err)
	}
	again := fetch(t, c, "q", 1)
	if len(again) != 1 || again[0].ID != j.ID || again[0].Attempt != 2 {
		t.Fatalf("after releasing with no delay, fetched %+v", again)
	}
}

func TestRetryJob(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 1})
	sent := send(t, c, "q", 1)
	j := fetchOne(t, c, "q")
	if err := c.Fail(ctx, j.Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	retried, err := c.RetryJob(ctx, sent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retried.State != drover.StateAvailable || retried.MaxAttempts != 2 || !retried.FinishedAt.IsZero() {
		t.Fatalf("retried job = %+v", retried)
	}
	if _, err := c.RetryJob(ctx, sent.ID); err == nil || errors.Is(err, drover.ErrJobNotFound) {
		t.Fatalf("retrying an unfinished job: err = %v", err)
	}
	if _, err := c.RetryJob(ctx, uuid.NewV7()); !errors.Is(err, drover.ErrJobNotFound) {
		t.Fatalf("retrying a missing job: err = %v", err)
	}
}

// The claim on a limited queue is two statements; they must share one transaction, or the
// second would count running jobs without the first's lock.
func TestClaimBatchIsOneTransaction(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "does not report a transaction id for a batch's implicit transaction")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunning: 1})
	var b pgx.Batch
	dbsqlc.QueueClaim(&b, c.sql.Rewrite, dbsqlc.ClaimJobsParams{Queue: "q", Max: 1})
	b.Queue("SELECT pg_current_xact_id_if_assigned()::text")
	br := pool(t).SendBatch(ctx, &b)
	defer br.Close()
	if _, _, err := dbsqlc.ReadClaim(br); err != nil {
		t.Fatal(err)
	}
	var xid *string
	if err := br.QueryRow().Scan(&xid); err != nil {
		t.Fatal(err)
	}
	if xid == nil {
		t.Fatal("the queue lock's transaction had ended before the batch's last statement")
	}
}

func TestRetryAtOnceRoundTrips(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{QueueDefaults: QueueConfig{DeadLetter: "dead"}})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{RetryDelay: -1})
	q, err := c.Queue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if q.Config.RetryDelay >= 0 || q.Config.DeadLetter != "dead" {
		t.Fatalf("config = %+v", q.Config)
	}
	if err := c.DeclareQueue(ctx, "q", q.Config); err != nil {
		t.Fatal(err)
	}
	again, err := c.Queue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if again.Config != q.Config {
		t.Fatalf("redeclaring with the read config changed it: %+v, then %+v", q.Config, again.Config)
	}
	dead, err := c.Queue(context.WithoutCancel(ctx), "dead")
	if err != nil {
		t.Fatal(err)
	}
	if dead.Config.DeadLetter != "" {
		t.Fatalf("the default dead-letter queue is its own: %+v", dead.Config)
	}
}

// Retrying a job whose budget is not spent leaves its budget to the queue.
func TestRetryJobKeepsQueueBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 3})
	sent := send(t, c, "q", 1)
	if _, err := c.CancelJob(ctx, sent.ID); err != nil {
		t.Fatal(err)
	}
	retried, err := c.RetryJob(ctx, sent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retried.MaxAttempts != 0 {
		t.Fatalf("MaxAttempts = %d, want 0 (the queue's)", retried.MaxAttempts)
	}
	if _, err := c.RetryJob(ctx, sent.ID); !errors.Is(err, drover.ErrJobState) {
		t.Fatalf("retrying an available job: err = %v, want ErrJobState", err)
	}
}

func TestSetPriority(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", 1)
	second := send(t, c, "q", 2)
	j, err := c.SetPriority(ctx, second.ID, 10)
	if err != nil || j.Priority != 10 {
		t.Fatalf("SetPriority = %+v, %v", j, err)
	}
	running := fetchOne(t, c, "q")
	if running.ID != second.ID {
		t.Fatalf("fetched %s, want the bumped job %s first", running.ID, second.ID)
	}
	if j, err := c.SetPriority(ctx, running.ID, -1); err != nil || j.Priority != -1 {
		t.Fatalf("SetPriority of a running job = %+v, %v", j, err)
	}
	if err := c.Complete(ctx, running.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetPriority(ctx, running.ID, 1); !errors.Is(err, drover.ErrJobState) {
		t.Errorf("SetPriority of a finished job: err = %v, want ErrJobState", err)
	}
	if _, err := c.SetPriority(ctx, uuid.NewV7(), 1); !errors.Is(err, drover.ErrJobNotFound) {
		t.Errorf("SetPriority of an unknown job: err = %v, want ErrJobNotFound", err)
	}
	if _, err := c.SetPriority(ctx, first.ID, 1<<40); !errors.Is(err, drover.ErrInvalid) {
		t.Errorf("SetPriority out of range: err = %v, want ErrInvalid", err)
	}
}
