package drovertest_test

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

func send(t *testing.T, m *drovertest.Memory, queue string, data any, opts ...drover.SendOption) drover.Sent {
	t.Helper()
	s, err := m.Send(t.Context(), queue, data, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func claim(t *testing.T, m *drovertest.Memory, queue string) *drover.RawJob {
	t.Helper()
	jobs, err := m.Fetch(t.Context(), queue, 1)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("fetched %d jobs from %q, %v; want 1", len(jobs), queue, err)
	}
	return jobs[0]
}

func TestSendKeepsOptions(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	at := time.Now().Add(time.Hour)
	id := uuid.NewV7()
	s := send(t, m, "q", map[string]int{"n": 1}, drover.ID(id), drover.Priority(3), drover.MaxAttempts(2), drover.At(at), drover.Tags("b", "a"))
	if s.ID != id || s.Duplicate {
		t.Fatalf("sent = %+v, want %s", s, id)
	}
	j := m.Job(id)
	if string(j.Data) != `{"n":1}` || j.Priority != 3 || j.MaxAttempts != 2 || !j.RunAt.Equal(at) || j.State != drover.StateScheduled ||
		!slices.Equal(j.Tags, []string{"b", "a"}) {
		t.Fatalf("job = %+v", j)
	}
	j.Tags[0] = "changed"
	if m.Job(id).Tags[0] != "b" {
		t.Error("changing a copy's tags changed the job's")
	}
	if now := send(t, m, "q", 1); m.Job(now.ID).State != drover.StateAvailable {
		t.Fatal("a job sent to run now is not ready")
	}
}

func TestSendDuplicates(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	first := send(t, m, "q", 1, drover.UniqueWhileQueued("k"))
	if dup := send(t, m, "q", 2, drover.UniqueWhileQueued("k")); !dup.Duplicate || dup.ID != first.ID {
		t.Errorf("same key = %+v, want a duplicate of %s", dup, first.ID)
	}
	if dup := send(t, m, "q", 2, drover.ID(first.ID)); !dup.Duplicate || dup.ID != first.ID {
		t.Errorf("same id = %+v, want a duplicate of %s", dup, first.ID)
	}
	if dup := send(t, m, "other", 2, drover.ID(first.ID)); !dup.Duplicate || dup.ID != (uuid.UUID{}) {
		t.Errorf("same id in another queue = %+v, want a duplicate of none", dup)
	}
	claim(t, m, "q")
	if s := send(t, m, "q", 3, drover.UniqueWhileQueued("k")); s.Duplicate {
		t.Error("a claimed job still held a while-queued key")
	}

	period := send(t, m, "p", 1, drover.UniqueFor("k", time.Hour))
	if dup := send(t, m, "p", 2, drover.UniqueFor("k", time.Hour)); !dup.Duplicate || dup.ID != period.ID {
		t.Errorf("same period = %+v, want a duplicate of %s", dup, period.ID)
	}

	sent, err := m.SendMany(t.Context(),
		drover.Message{Queue: "b", Data: 1, Options: []drover.SendOption{drover.UniqueWhileUnfinished("k")}},
		drover.Message{Queue: "b", Data: 2, Options: []drover.SendOption{drover.UniqueWhileUnfinished("k")}},
	)
	if err != nil || sent[0].Duplicate || !sent[1].Duplicate || sent[1].ID != sent[0].ID {
		t.Errorf("a batch holding one key twice = %+v, %v; want the second a duplicate of the first", sent, err)
	}
}

func TestSendDebounce(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	first := send(t, m, "q", 1, drover.Debounce("k"))
	second := send(t, m, "q", 2, drover.Debounce("k"), drover.Priority(5), drover.Tags("new"))
	if !second.Duplicate || second.ID != first.ID {
		t.Fatalf("second debounce = %+v, want it to replace %s", second, first.ID)
	}
	if j := m.Job(first.ID); string(j.Data) != "2" || j.Priority != 5 || !slices.Equal(j.Tags, []string{"new"}) {
		t.Fatalf("debounced job = %+v, want the newest payload", j)
	}
	claim(t, m, "q")
	if third := send(t, m, "q", 3, drover.Debounce("k")); third.Duplicate || third.ID == first.ID {
		t.Fatalf("debounce after the claim = %+v, want a new job", third)
	}
}

func TestSendDependencies(t *testing.T) {
	ctx := t.Context()
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	a, b := send(t, m, "q", "a"), send(t, m, "q", "b")
	both := send(t, m, "q", "both", drover.DependsOn(a.ID, b.ID))
	after := send(t, m, "q", "after", drover.AfterFinished(a.ID, b.ID))
	if j := m.Job(both.ID); j.State != drover.StatePending || !slices.Equal(j.DependsOn, []uuid.UUID{a.ID, b.ID}) {
		t.Fatalf("dependent job = %+v, want it pending on both", j)
	}
	ja := claim(t, m, "q")
	if err := m.Complete(ctx, ja.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	if s := m.Job(both.ID).State; s != drover.StatePending {
		t.Fatalf("with one of two done, state = %s, want pending", s)
	}
	jb := claim(t, m, "q")
	if err := m.Fail(ctx, jb.Lease(), drover.Failure{}); err != nil {
		t.Fatal(err)
	}
	j := m.Job(both.ID)
	var reason struct{ Message string }
	if err := json.Unmarshal(j.Error, &reason); err != nil || j.State != drover.StateCancelled || reason.Message != "dependency "+b.ID.String()+" did not complete" {
		t.Errorf("job needing a failed one = %+v, want it cancelled", j)
	}
	if s := m.Job(after.ID).State; s != drover.StateAvailable {
		t.Errorf("job after both finished = %s, want available", s)
	}
	if late := send(t, m, "q", "late", drover.DependsOn(b.ID)); m.Job(late.ID).State != drover.StateCancelled {
		t.Error("a job sent to need a failed one was not cancelled")
	}
}

func TestSendManyWaitsWithinBatch(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	parent, child := uuid.NewV7(), uuid.NewV7()
	_, err := m.SendMany(t.Context(),
		drover.Message{Queue: "q", Data: "child", Options: []drover.SendOption{drover.ID(child), drover.DependsOn(parent)}},
		drover.Message{Queue: "q", Data: "parent", Options: []drover.SendOption{drover.ID(parent)}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if s := m.Job(child).State; s != drover.StatePending {
		t.Fatalf("child = %s, want pending on a parent later in the batch", s)
	}
	j := claim(t, m, "q")
	if j.ID != parent {
		t.Fatalf("claimed %s, want the parent", j.ID)
	}
	if err := m.Cancel(t.Context(), j.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	if s := m.Job(child).State; s != drover.StateCancelled {
		t.Fatalf("child of a cancelled parent = %s, want cancelled", s)
	}
}

func TestSendRefuses(t *testing.T) {
	ctx := t.Context()
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}})
	if _, err := m.Send(ctx, "q", 1, drover.UniqueFor("k", 0)); !errors.Is(err, drover.ErrInvalid) {
		t.Errorf("a period of zero: err = %v, want ErrInvalid", err)
	}
	if _, err := m.Send(ctx, "q", 1, drover.Tags("a", "a")); !errors.Is(err, drover.ErrInvalid) {
		t.Errorf("a tag given twice: err = %v, want ErrInvalid", err)
	}
	if _, err := m.Send(ctx, "missing", 1); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Errorf("unknown queue: err = %v, want ErrQueueNotFound", err)
	}
	if _, err := m.Send(ctx, "q", 1, drover.DependsOn(uuid.NewV7())); !errors.Is(err, drover.ErrJobNotFound) {
		t.Errorf("unknown dependency: err = %v, want ErrJobNotFound", err)
	}
	if _, err := m.SendMany(ctx, drover.Message{Queue: "q", Data: 1}, drover.Message{Queue: "missing", Data: 2}); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Errorf("a batch naming an unknown queue: err = %v, want ErrQueueNotFound", err)
	}
	if d, _ := m.Depth(ctx, "q"); d.Available != 0 {
		t.Errorf("a refused batch left %d jobs", d.Available)
	}
	if _, err := m.GetJob(ctx, uuid.NewV7()); !errors.Is(err, drover.ErrJobNotFound) {
		t.Errorf("GetJob of an unknown id: err = %v, want ErrJobNotFound", err)
	}
}
