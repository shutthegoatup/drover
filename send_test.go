package drover

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
	"uuid"
)

func TestSend(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{Trace: func(context.Context) json.RawMessage {
		return json.RawMessage(`{"traceparent":"00-abc-def-01"}`)
	}})
	declare(t, c, "q", QueueConfig{})

	now := send(t, c, "q", map[string]int{"n": 1})
	later := send(t, c, "q", 2, After(time.Minute))
	at := send(t, c, "q", 3, At(clock.Now().Add(-time.Hour)), MaxAttempts(9))
	chosen := uuid.NewV7()
	mine := send(t, c, "q", 4, ID(chosen))

	tests := []struct {
		name  string
		sent  Sent
		state State
		runAt time.Time
	}{
		{"now", now, StateAvailable, clock.Now()},
		{"after", later, StateScheduled, clock.Now().Add(time.Minute)},
		{"at", at, StateAvailable, clock.Now().Add(-time.Hour)},
		{"chosen id", mine, StateAvailable, clock.Now()},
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
	if again := send(t, c, "q", 5, ID(chosen)); !again.Duplicate {
		t.Error("a second job with the same id was sent")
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
	if _, err := c.GetJob(ctx, sent.ID); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("a job sent in a rolled-back transaction exists: %v", err)
	}
}

func TestSendManyIsAllOrNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	_, err := c.SendMany(ctx, Message{Queue: "q", Data: 1}, Message{Queue: "missing", Data: 2})
	if !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("err = %v, want ErrQueueNotFound", err)
	}
	if d, err := c.Depth(ctx, "q"); err != nil || d.Available != 0 {
		t.Fatalf("depth after a failed SendMany = %+v, %v", d, err)
	}
	sent, err := c.SendMany(ctx,
		Message{Queue: "q", Data: 1, Options: []SendOption{UniqueWhileQueued("k")}},
		Message{Queue: "q", Data: 2, Options: []SendOption{UniqueWhileQueued("k")}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if sent[0].Duplicate || !sent[1].Duplicate {
		t.Fatalf("sent = %+v, want the second a duplicate", sent)
	}
}

func TestUniqueScopes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name string
		opt  SendOption
		// held reports whether the key is still held after each step of the job's life.
		queued, running, completed bool
	}{
		{"while queued", UniqueWhileQueued("k"), true, false, false},
		{"while unfinished", UniqueWhileUnfinished("k"), true, true, false},
		{"for a period", UniqueFor("k", time.Hour), true, true, true},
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
				if dup := send(t, c.With(tx), "q", 2, tt.opt).Duplicate; dup != held {
					t.Errorf("%s: duplicate = %v, want %v", step, dup, held)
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
	if first := send(t, c, "q", 1, UniqueFor("k", 10*time.Minute)); first.Duplicate {
		t.Fatal("first send was a duplicate")
	}
	clock.Advance(9 * time.Minute)
	if !send(t, c, "q", 2, UniqueFor("k", 10*time.Minute)).Duplicate {
		t.Fatal("a send in the same slot was not a duplicate")
	}
	clock.Advance(time.Minute)
	if send(t, c, "q", 3, UniqueFor("k", 10*time.Minute)).Duplicate {
		t.Fatal("a send in the next slot was a duplicate")
	}
}

func TestCancelledJobFreesPeriodKey(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", 1, UniqueFor("k", time.Hour))
	if _, err := c.CancelJob(t.Context(), first.ID); err != nil {
		t.Fatal(err)
	}
	if send(t, c, "q", 2, UniqueFor("k", time.Hour)).Duplicate {
		t.Fatal("a cancelled job still held its key")
	}
	if _, err := c.RetryJob(t.Context(), first.ID); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("retrying a job whose key was taken: err = %v, want ErrDuplicate", err)
	}
}

func TestRetriedJobLeavesQueuedKey(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1, UniqueWhileQueued("k"))
	j := fetchOne(t, c, "q")
	if err := c.Fail(t.Context(), j.Lease(), Failure{}); err != nil {
		t.Fatal(err)
	}
	if send(t, c, "q", 2, UniqueWhileQueued("k")).Duplicate {
		t.Fatal("a retrying job held a while-queued key")
	}
}

func TestDebounce(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", map[string]int{"v": 1}, Debounce("k"), After(time.Minute))
	if first.Duplicate {
		t.Fatal("first debounced send was a duplicate")
	}
	clock.Advance(30 * time.Second)
	second := send(t, c, "q", map[string]int{"v": 2}, Debounce("k"), After(time.Minute))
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
	skipOnYugabyte(t, "does not report lock waits in pg_stat_activity")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", map[string]int{"v": 1}, Debounce("k"))

	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if got := fetch(t, c.With(tx), "q", 1); len(got) != 1 {
		t.Fatal("nothing to fetch")
	}
	result := make(chan Sent, 1)
	go func() {
		sent, err := c.Send(context.WithoutCancel(ctx), "q", map[string]int{"v": 2}, Debounce("k"))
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
	if j := getJob(t, c, first.ID); string(j.Data) != `{"v": 1}` || j.State != StateRunning {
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
		opts  []SendOption
	}{
		{"empty queue", "", 1, nil},
		{"empty key", "q", 1, []SendOption{UniqueWhileQueued("")}},
		{"no period", "q", 1, []SendOption{UniqueFor("k", 0)}},
		{"invalid JSON", "q", json.RawMessage(`{`), nil},
		{"negative attempts", "q", 1, []SendOption{MaxAttempts(-1)}},
		{"unencodable data", "q", func() {}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := c.Send(t.Context(), tt.queue, tt.data, tt.opts...); !errors.Is(err, ErrInvalid) {
				t.Errorf("err = %v, want ErrInvalid", err)
			}
		})
	}
	_, err := c.Send(t.Context(), "missing", 1)
	if !errors.Is(err, ErrQueueNotFound) || errors.Is(err, ErrInvalid) {
		t.Errorf("unknown queue: err = %v, want ErrQueueNotFound alone", err)
	}
}

func TestDebounceWithExistingID(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	first := send(t, c, "q", 1)
	again := send(t, c, "q", 2, ID(first.ID), Debounce("k"))
	if !again.Duplicate {
		t.Fatalf("a debounced send with a taken id = %+v, want a duplicate", again)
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
