package drover

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Tests that need Postgres read DROVER_TEST_DATABASE_URL. Without it they skip, unless CI
// is set, where they fail.
var testPool = sync.OnceValues(func() (*pgxpool.Pool, error) {
	url := os.Getenv("DROVER_TEST_DATABASE_URL")
	if url == "" {
		return nil, nil
	}
	return pgxpool.New(context.Background(), url)
})

func pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	p, err := testPool()
	if err != nil {
		t.Fatal(err)
	}
	if p == nil {
		if os.Getenv("CI") != "" {
			t.Fatal("DROVER_TEST_DATABASE_URL is not set")
		}
		t.Skip("DROVER_TEST_DATABASE_URL is not set")
	}
	return p
}

// skipOnYugabyte skips a test that needs what YugabyteDB lacks, saying why.
func skipOnYugabyte(t testing.TB, why string) {
	t.Helper()
	var version string
	if err := pool(t).QueryRow(t.Context(), "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(version, "-YB-") {
		t.Skip("YugabyteDB " + why)
	}
}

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
		cfg.Schema = fmt.Sprintf("drover_test_%x", rand.Uint64())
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
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+cfg.Schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := c.Migrate(t.Context()); err != nil {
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

func send(t testing.TB, c *Client, queue string, data any, opts ...SendOption) Sent {
	t.Helper()
	sent, err := c.Send(t.Context(), queue, data, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return sent
}

func fetch(t testing.TB, c *Client, queue string, n int) []*RawJob {
	t.Helper()
	jobs, err := c.Fetch(t.Context(), queue, n)
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

func fetchOne(t testing.TB, c *Client, queue string) *RawJob {
	t.Helper()
	jobs := fetch(t, c, queue, 1)
	if len(jobs) != 1 {
		t.Fatalf("fetched %d jobs from %q, want 1", len(jobs), queue)
	}
	return jobs[0]
}

func getJob(t testing.TB, c *Client, id uuid.UUID) *RawJob {
	t.Helper()
	j, err := c.GetJob(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}
