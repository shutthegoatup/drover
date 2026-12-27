package droverpg

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

func TestSend(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{Trace: func(context.Context) json.RawMessage {
		return json.RawMessage(`{"traceparent":"00-abc-def-01"}`)
	}})
	declare(t, c, "q", QueueConfig{})

	now := send(t, c, "q", map[string]int{"n": 1})
	later := send(t, c, "q", 2, drover.After(time.Minute))
	at := send(t, c, "q", 3, drover.At(clock.Now().Add(-time.Hour)), drover.MaxAttempts(9))
	chosen := uuid.NewV7()
	mine := send(t, c, "q", 4, drover.ID(chosen))

	tests := []struct {
		name  string
		sent  drover.Sent
		state drover.State
		runAt time.Time
	}{
		{"now", now, drover.StateAvailable, clock.Now()},
		{"after", later, drover.StateScheduled, clock.Now().Add(time.Minute)},
		{"at", at, drover.StateAvailable, clock.Now().Add(-time.Hour)},
		{"chosen id", mine, drover.StateAvailable, clock.Now()},
	}
	for _, tt := range tests {
		j := getJob(t, c, tt.sent.ID)
		if j.State != tt.state || !j.RunAt.Equal(tt.runAt) {
			t.Errorf("%s: state %s at %v, want %s at %v", tt.name, j.State, j.RunAt, tt.state, tt.runAt)
		}
		if string(j.Trace) != `{"traceparent": "00-abc-def-01"}` {
			t.Errorf("%s: trace = %s", tt.name, j.Trace)
		}
		if tt.sent.ID[6]>>4 != 7 {
			t.Errorf("%s: id %s is not a UUIDv7", tt.name, tt.sent.ID)
		}
	}
	if mine.ID != chosen {
		t.Errorf("chosen id %s, sent %s", chosen, mine.ID)
	}
	if j := getJob(t, c, at.ID); j.MaxAttempts != 9 {
		t.Errorf("MaxAttempts = %d, want 9", j.MaxAttempts)
	}
	if again := send(t, c, "q", 5, drover.ID(chosen)); !again.Duplicate || again.ID != chosen {
		t.Errorf("a second job with the same id = %+v, want a duplicate of %s", again, chosen)
	}
}

func TestSendRollsBackWithTransaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sent := send(t, c.With(tx), "q", 1)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetJob(ctx, sent.ID); !errors.Is(err, drover.ErrJobNotFound) {
		t.Fatalf("a job sent in a rolled-back transaction exists: %v", err)
	}
}

func TestSendManyIsAllOrNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	_, err := c.SendMany(ctx, drover.Message{Queue: "q", Data: 1}, drover.Message{Queue: "missing", Data: 2})
	if !errors.Is(err, drover.ErrQueueNotFound) {
		t.Fatalf("err = %v, want ErrQueueNotFound", err)
	}
	if d, err := c.Depth(ctx, "q"); err != nil || d.Available != 0 {
		t.Fatalf("depth after a failed SendMany = %+v, %v", d, err)
	}
	sent, err := c.SendMany(ctx,
		drover.Message{Queue: "q", Data: 1, Options: []drover.SendOption{drover.UniqueWhileQueued("k")}},
		drover.Message{Queue: "q", Data: 2, Options: []drover.SendOption{drover.UniqueWhileQueued("k")}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if sent[0].Duplicate || !sent[1].Duplicate || sent[1].ID != sent[0].ID {
		t.Fatalf("sent = %+v, want the second a duplicate of the first", sent)
	}
}

func TestUniqueScopes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name string
		opt  drover.SendOption
		// held reports whether the key is still held after each step of the job's life.
		queued, running, completed bool
	}{
		{"while queued", drover.UniqueWhileQueued("k"), true, false, false},
		{"while unfinished", drover.UniqueWhileUnfinished("k"), true, true, false},
		{"for a period", drover.UniqueFor("k", time.Hour), true, true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c, _ := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{})
			first := send(t, c, "q", 1, tt.opt)
			check := func(step string, held bool) {
				t.Helper()
				tx, err := pool(t).Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				dup := send(t, c.With(tx), "q", 2, tt.opt)
				if dup.Duplicate != held {
					t.Errorf("%s: duplicate = %v, want %v", step, dup.Duplicate, held)
				}
				if held && dup.ID != first.ID {
					t.Errorf("%s: duplicate of %s, want of %s", step, dup.ID, first.ID)
				}
			}
			check("queued", tt.queued)
			j := fetchOne(t, c, "q")
			if j.ID != first.ID {
				t.Fatal("fetched the wrong job")
			}
			check("running", tt.running)
			if err := c.Complete(ctx, j.Lease(), nil); err != nil {
				t.Fatal(err)
			}
			check("completed", tt.completed)
		})
	}
}

func TestUniqueForSlots(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	// The clock starts on the hour, so ten-minute slots start at :00, :10, ...
	first := send(t, c, "q", 1, drover.UniqueFor("k", 10*time.Minute))
	if first.Duplicate {
		t.Fatal("first send was a duplicate")
	}
	clock.Advance(9 * time.Minute)
	if dup := send(t, c, "q", 2, drover.UniqueFor("k", 10*time.Minute)); !dup.Duplicate || dup.ID != first.ID {
		t.Fatalf("a send in the same slot = %+v, want a duplicate of %s", dup, first.ID)
	}
	clock.Advance(time.Minute)
	if send(t, c, "q", 3, drover.UniqueFor("k", 10*time.Minute)).Duplicate {
		t.Fatal("a send in the next slot was a duplicate")
	}
}

func TestCancelledJobFreesPeriodKey(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", 1, drover.UniqueFor("k", time.Hour))
	if _, err := c.CancelJob(t.Context(), first.ID); err != nil {
		t.Fatal(err)
	}
	if send(t, c, "q", 2, drover.UniqueFor("k", time.Hour)).Duplicate {
		t.Fatal("a cancelled job still held its key")
	}
	if _, err := c.RetryJob(t.Context(), first.ID); !errors.Is(err, drover.ErrDuplicate) {
		t.Fatalf("retrying a job whose key was taken: err = %v, want ErrDuplicate", err)
	}
}

func TestRetriedJobLeavesQueuedKey(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1, drover.UniqueWhileQueued("k"))
	j := fetchOne(t, c, "q")
	if err := c.Fail(t.Context(), j.Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	if send(t, c, "q", 2, drover.UniqueWhileQueued("k")).Duplicate {
		t.Fatal("a retrying job held a while-queued key")
	}
}

func TestDebounce(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", map[string]int{"v": 1}, drover.Debounce("k"), drover.After(time.Minute))
	if first.Duplicate {
		t.Fatal("first debounced send was a duplicate")
	}
	clock.Advance(30 * time.Second)
	second := send(t, c, "q", map[string]int{"v": 2}, drover.Debounce("k"), drover.After(time.Minute))
	if !second.Duplicate || second.ID != first.ID {
		t.Fatalf("second debounced send = %+v, want it to replace %s", second, first.ID)
	}
	j := getJob(t, c, first.ID)
	if string(j.Data) != `{"v": 2}` || !j.RunAt.Equal(clock.Now().Add(time.Minute)) {
		t.Fatalf("debounced job: data %s, run at %v; want the newest payload a minute from now", j.Data, j.RunAt)
	}
	if keyed, err := c.JobsByKey(t.Context(), "q", "k"); err != nil || len(keyed) != 1 {
		t.Fatalf("JobsByKey = %d jobs, %v", len(keyed), err)
	}
}

// A debounced send that meets the job it would replace being claimed must not change the
// running job; it sends a new one.
func TestDebounceAgainstFetchInterleaved(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "does not report lock waits in pg_stat_activity")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", map[string]int{"v": 1}, drover.Debounce("k"))

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if got := fetch(t, c.With(tx), "q", 1); len(got) != 1 {
		t.Fatal("nothing to fetch")
	}
	result := make(chan drover.Sent, 1)
	go func() {
		sent, err := c.Send(context.WithoutCancel(ctx), "q", map[string]int{"v": 2}, drover.Debounce("k"))
		if err != nil {
			t.Error(err)
		}
		result <- sent
	}()
	awaitLockWait(t, c)
	select {
	case s := <-result:
		t.Fatalf("debounce did not wait for the claim: %+v", s)
	default:
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	second := <-result
	if second.Duplicate || second.ID == first.ID {
		t.Fatalf("debounce against a claimed job = %+v, want a new job", second)
	}
	if j := getJob(t, c, first.ID); string(j.Data) != `{"v": 1}` || j.State != drover.StateRunning {
		t.Fatalf("the claimed job changed: %+v", j)
	}
}

func TestSendRejects(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	tests := []struct {
		name  string
		queue string
		data  any
		opts  []drover.SendOption
	}{
		{"empty queue", "", 1, nil},
		{"empty key", "q", 1, []drover.SendOption{drover.UniqueWhileQueued("")}},
		{"no period", "q", 1, []drover.SendOption{drover.UniqueFor("k", 0)}},
		{"invalid JSON", "q", json.RawMessage(`{`), nil},
		{"negative attempts", "q", 1, []drover.SendOption{drover.MaxAttempts(-1)}},
		{"unencodable data", "q", func() {}, nil},
		{"debounce without a key", "q", 1, []drover.SendOption{func(o *drover.SendOptions) { o.Debounce = true }}},
		{"debounce for a period", "q", 1, []drover.SendOption{func(o *drover.SendOptions) {
			o.Unique, o.Debounce = &drover.Unique{Key: "k", Scope: drover.UniquePeriod, Period: time.Hour}, true
		}}},
		{"no scope", "q", 1, []drover.SendOption{func(o *drover.SendOptions) { o.Unique = &drover.Unique{Key: "k"} }}},
		{"unknown scope", "q", 1, []drover.SendOption{func(o *drover.SendOptions) { o.Unique = &drover.Unique{Key: "k", Scope: "bogus"} }}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := c.Send(t.Context(), tt.queue, tt.data, tt.opts...); !errors.Is(err, drover.ErrInvalid) {
				t.Errorf("err = %v, want ErrInvalid", err)
			}
		})
	}
	_, err := c.Send(t.Context(), "missing", 1)
	if !errors.Is(err, drover.ErrQueueNotFound) || errors.Is(err, drover.ErrInvalid) {
		t.Errorf("unknown queue: err = %v, want ErrQueueNotFound alone", err)
	}
}

func TestDebounceWithExistingID(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", 1)
	again := send(t, c, "q", 2, drover.ID(first.ID), drover.Debounce("k"))
	if !again.Duplicate || again.ID != first.ID {
		t.Fatalf("a debounced send with a taken id = %+v, want a duplicate of %s", again, first.ID)
	}
}

// A debounce whose id is taken must not abort the caller's transaction, and reports the job
// that holds the id, as it does outside one.
func TestDebounceWithExistingIDInTransaction(t *testing.T) {
	t.Parallel()
	for _, handBegun := range []bool{false, true} {
		t.Run(map[bool]string{false: "pgx.Tx", true: "hand-begun"}[handBegun], func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, _ := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{})
			first := send(t, c, "q", 1)
			var db DB
			if handBegun {
				conn, err := pool(t).Acquire(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Release()
				if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
					t.Fatal(err)
				}
				defer conn.Exec(context.WithoutCancel(ctx), "ROLLBACK")
				db = conn
			} else {
				tx, err := pool(t).Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				db = tx
			}
			bound := c.With(db)
			again, err := bound.Send(ctx, "q", 2, drover.ID(first.ID), drover.Debounce("k"))
			if err != nil || !again.Duplicate || again.ID != first.ID {
				t.Fatalf("a debounce on a taken id in a transaction = %+v, %v; want a duplicate of %s", again, err, first.ID)
			}
			if _, err := bound.Send(ctx, "q", 3); err != nil {
				t.Fatalf("the transaction is unusable after the debounce: %v", err)
			}
		})
	}
}

func TestDuplicateReportsWhatTookItsPlace(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	for _, q := range []string{"retried", "other", "debounced", "dependent"} {
		declare(t, c, q, QueueConfig{})
	}

	// A send repeated after its job was claimed, while another job holds the key it held,
	// is a duplicate of its own job: so a sender retrying a send it never heard back from
	// learns that it was sent.
	mine := send(t, c, "retried", 1, drover.UniqueWhileQueued("k"))
	fetchOne(t, c, "retried")
	holder := send(t, c, "retried", 2, drover.UniqueWhileQueued("k"))
	if again := send(t, c, "retried", 1, drover.ID(mine.ID), drover.UniqueWhileQueued("k")); !again.Duplicate || again.ID != mine.ID {
		t.Errorf("repeated send = %+v, want a duplicate of %s, not of %s", again, mine.ID, holder.ID)
	}

	if dup := send(t, c, "other", 1, drover.ID(mine.ID)); !dup.Duplicate || dup.ID != (uuid.UUID{}) {
		t.Errorf("a send taking an id of another queue's job = %+v, want a duplicate of none", dup)
	}

	running := send(t, c, "debounced", 1, drover.UniqueWhileUnfinished("k"))
	fetchOne(t, c, "debounced")
	if dup := send(t, c, "debounced", 2, drover.Debounce("k")); !dup.Duplicate || dup.ID != running.ID {
		t.Errorf("a debounce on a key held by a running job = %+v, want a duplicate of %s", dup, running.ID)
	}

	parent := send(t, c, "dependent", 1)
	child := send(t, c, "dependent", 2, drover.DependsOn(parent.ID))
	if dup := send(t, c, "dependent", 2, drover.ID(child.ID), drover.DependsOn(parent.ID)); !dup.Duplicate || dup.ID != child.ID {
		t.Errorf("a dependent send with a taken id = %+v, want a duplicate of %s", dup, child.ID)
	}
}

func TestSendNilRawMessageIsNull(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	sent := send(t, c, "q", json.RawMessage(nil))
	if j := getJob(t, c, sent.ID); string(j.Data) != "null" {
		t.Fatalf("data = %s, want null", j.Data)
	}
}
