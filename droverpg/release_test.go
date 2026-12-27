package droverpg

import (
	"testing"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

func raw(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := pool(t).Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func waitingJobs(t *testing.T, c *Client) int {
	t.Helper()
	var n int
	if err := pool(t).QueryRow(t.Context(), "SELECT count(*) FROM "+c.Schema()+".job WHERE state = 'pending'").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A job a batch inserts cancelled releases those of the batch that wait for it, without a
// supervisor.
func TestSendManyParentCancelledAtSend(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	failed := send(t, c, "q", "failed").ID
	raw(t, "UPDATE "+c.Schema()+".job SET state = 'failed', finished_at = now() WHERE id = $1", failed)
	a, b, after, d := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	if _, err := c.SendMany(t.Context(),
		drover.Message{Queue: "q", Data: "a", Options: []drover.SendOption{drover.ID(a), drover.DependsOn(failed)}},
		drover.Message{Queue: "q", Data: "b", Options: []drover.SendOption{drover.ID(b), drover.DependsOn(a)}},
		drover.Message{Queue: "q", Data: "after", Options: []drover.SendOption{drover.ID(after), drover.AfterFinished(a)}},
		drover.Message{Queue: "q", Data: "d", Options: []drover.SendOption{drover.ID(d), drover.DependsOn(b)}},
	); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, a, drover.StateCancelled)
	wantState(t, c, b, drover.StateCancelled)
	wantState(t, c, d, drover.StateCancelled)
	wantState(t, c, after, drover.StateAvailable)
}

// The release pass reads a slice of the dependency table a pass, and starts again from the
// beginning once it reaches the end.
func TestSupervisorReleasesInSlices(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	strand := func(n int) []uuid.UUID {
		t.Helper()
		var children []uuid.UUID
		for range n {
			parent := send(t, c, "q", "parent").ID
			children = append(children, send(t, c, "q", "child", drover.DependsOn(parent)).ID)
			raw(t, "UPDATE "+c.Schema()+".job SET state = 'completed', finished_at = now() WHERE id = $1", parent)
		}
		return children
	}
	children := strand(6)
	s := NewSupervisor(c, SupervisorConfig{BatchSize: 2})
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := waitingJobs(t, c); n != 4 {
		t.Fatalf("after one pass of a slice of 2, %d jobs wait, want 4", n)
	}
	for range 3 {
		if err := s.RunOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range children {
		wantState(t, c, id, drover.StateAvailable)
	}
	later := strand(1)
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, later[0], drover.StateAvailable)
}

// Jobs sent waiting while a sweep runs come after where it began, and must not keep it from
// starting again to reach a job it has passed.
func TestSupervisorSweepEndsWhileJobsArrive(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	pair := func() (parent, child uuid.UUID) {
		t.Helper()
		parent = send(t, c, "q", "parent").ID
		return parent, send(t, c, "q", "child", drover.DependsOn(parent)).ID
	}
	first, waits := pair()
	pair()
	pair()
	s := NewSupervisor(c, SupervisorConfig{BatchSize: 2})
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	raw(t, "UPDATE "+c.Schema()+".job SET state = 'completed', finished_at = now() WHERE id = $1", first)
	for range 10 {
		pair()
		pair()
		if err := s.RunOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	wantState(t, c, waits, drover.StateAvailable)
}

// A finished job others still wait for keeps its outcome until they are released: retention
// leaves it, and deleting its queue releases them first.
func TestWaitedForJobOutlivesDeletion(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "parents", QueueConfig{})
	declare(t, c, "children", QueueConfig{})
	parent := send(t, c, "parents", "parent").ID
	child := send(t, c, "children", "child", drover.DependsOn(parent)).ID
	raw(t, "UPDATE "+c.Schema()+".job SET state = 'completed', finished_at = now() - interval '1 day' WHERE id = $1", parent)
	raw(t, "UPDATE "+c.Schema()+".queue SET retention = '0'")
	if _, err := c.queries.DeleteFinished(t.Context(), c.conn(), dbsqlc.DeleteFinishedParams{Max: 100}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, parent, drover.StateCompleted)
	if err := c.DeleteQueue(t.Context(), "parents"); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, child, drover.StateAvailable)
}

// Migrating dependencies away cancels the jobs still waiting rather than running them before
// the jobs they need.
func TestMigrateDownCancelsWaitingJobs(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	parent := send(t, c, "q", "parent").ID
	child := send(t, c, "q", "child", drover.DependsOn(parent)).ID
	if err := migrator(t, c).MigrateTo(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := pool(t).QueryRow(t.Context(), "SELECT state FROM "+c.Schema()+".job WHERE id = $1", child).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "cancelled" {
		t.Fatalf("a job waiting when dependencies were migrated away is %s, want cancelled", state)
	}
	if err := migrator(t, c).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, parent, drover.StateAvailable)
	if n := waitingJobs(t, c); n != 0 {
		t.Fatalf("%d jobs wait after migrating back up", n)
	}
}
