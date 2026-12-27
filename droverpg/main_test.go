package droverpg

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

// testClock is a clock a test moves by hand.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// newClient returns a client on a fresh, migrated schema that the test drops when it ends,
// and the clock its statements read.
func newClient(t testing.TB, cfg Config) (*Client, *testClock) {
	t.Helper()
	p := pool(t)
	clock := newTestClock()
	if cfg.Schema == "" {
		cfg.Schema = pgtest.Schema(t)
	}
	if cfg.Now == nil {
		cfg.Now = clock.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(t.Output(), nil))
	}
	c, err := New(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator(t, c).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c, clock
}

// awaitLockWait returns once a session that holds or awaits a lock on one of the client's
// schema's tables is waiting on a lock. It watches on a connection of its own: the sessions
// it waits for hold pool connections until it returns, and on a small pool they can hold
// them all.
func awaitLockWait(t testing.TB, c *Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, pool(t).Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		// By the locks the session holds on the schema's tables, not its query's text, which
		// pg_stat_activity cuts at track_activity_query_size before a long query names the schema.
		err := conn.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_stat_activity AS a
			WHERE a.wait_event_type = 'Lock' AND EXISTS (
				SELECT FROM pg_locks AS l
				JOIN pg_class AS r ON r.oid = l.relation
				JOIN pg_namespace AS n ON n.oid = r.relnamespace
				WHERE l.pid = a.pid AND n.nspname = $1
			)
		)`, c.Schema()).Scan(&waiting)
		if err != nil {
			t.Fatalf("waiting for a lock wait: %v", err)
		}
		if waiting {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("no session waited on a lock")
		case <-tick.C:
		}
	}
}

func declare(t testing.TB, c *Client, name string, cfg QueueConfig) {
	t.Helper()
	if err := c.DeclareQueue(t.Context(), name, cfg); err != nil {
		t.Fatal(err)
	}
}

func send(t testing.TB, c *Client, queue string, data any, opts ...drover.SendOption) drover.Sent {
	t.Helper()
	sent, err := c.Send(t.Context(), queue, data, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return sent
}

func fetch(t testing.TB, c *Client, queue string, n int) []*drover.RawJob {
	t.Helper()
	jobs, err := c.Fetch(t.Context(), queue, n)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func fetchOne(t testing.TB, c *Client, queue string) *drover.RawJob {
	t.Helper()
	jobs := fetch(t, c, queue, 1)
	if len(jobs) != 1 {
		t.Fatalf("fetched %d jobs from %q, want 1", len(jobs), queue)
	}
	return jobs[0]
}

func getJob(t testing.TB, c *Client, id uuid.UUID) *drover.RawJob {
	t.Helper()
	j, err := c.GetJob(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// migrator returns a Migrator for the client's schema, on the client's connection.
func migrator(t testing.TB, c *Client) *drovermigrate.Migrator {
	t.Helper()
	mg, err := drovermigrate.New(c.db, drovermigrate.Config{Schema: c.Schema(), Logger: c.logger})
	if err != nil {
		t.Fatal(err)
	}
	return mg
}

func pool(t testing.TB) *pgxpool.Pool { return pgtest.Pool(t) }

func knownVersions(t testing.TB) int {
	t.Helper()
	steps, err := drovermigrate.Files("", drovermigrate.FormatGoose)
	if err != nil {
		t.Fatal(err)
	}
	return len(steps)
}
