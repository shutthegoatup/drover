package droverpg

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"

	"github.com/shutthegoatup/drover"
)

func sqlDB(t *testing.T) *sql.DB {
	t.Helper()
	db := stdlib.OpenDBFromPool(pool(t))
	t.Cleanup(func() { db.Close() })
	return db
}

func beginSQL(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	return tx
}

func TestSendInSQLTx(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	db := sqlDB(t)

	if _, err := c.With(SQLTx(beginSQL(t, db))).Send(ctx, "missing", 1); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Fatalf("sending to a missing queue: err = %v", err)
	}
	for _, commit := range []bool{true, false} {
		key := fmt.Sprint("key-", commit)
		tx := beginSQL(t, db)
		bound := c.With(SQLTx(tx))
		sent, err := bound.Send(ctx, "q", map[string]int{"n": 1}, drover.After(time.Minute), drover.MaxAttempts(3), drover.UniqueWhileQueued(key))
		if err != nil {
			t.Fatal(err)
		}
		if dup, err := bound.Send(ctx, "q", 5, drover.UniqueWhileQueued(key)); err != nil || !dup.Duplicate {
			t.Fatalf("a second send with the key: %+v, %v", dup, err)
		}
		many, err := bound.SendMany(ctx, drover.Message{Queue: "q", Data: 2}, drover.Message{Queue: "q", Data: 3})
		if err != nil {
			t.Fatal(err)
		}
		debounced, err := bound.Send(ctx, "q", 4, drover.Debounce(key+"-debounce"))
		if err != nil {
			t.Fatal(err)
		}
		ids := []drover.Sent{sent, many[0], many[1], debounced}

		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			for _, s := range ids {
				getJob(t, c, s.ID)
			}
			if j := getJob(t, c, sent.ID); j.State != drover.StateScheduled || j.MaxAttempts != 3 || string(j.Data) != `{"n": 1}` {
				t.Errorf("committed job = %+v", j)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			for _, s := range ids {
				if _, err := c.GetJob(ctx, s.ID); !errors.Is(err, drover.ErrJobNotFound) {
					t.Errorf("job %s outlived its rolled back transaction: %v", s.ID, err)
				}
			}
		}
	}
}

func TestSettleInSQLTx(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{RetryDelay: -1})
	db := sqlDB(t)

	for _, commit := range []bool{true, false} {
		sent := send(t, c, "q", 1)
		j := fetchOne(t, c, "q")
		tx := beginSQL(t, db)
		bound := c.With(SQLTx(tx))
		if _, err := bound.Extend(ctx, drover.Heartbeat{Lease: j.Lease(), Progress: json.RawMessage(`1`)}); err != nil {
			t.Fatal(err)
		}
		if err := bound.Complete(ctx, j.Lease(), json.RawMessage(`{"ok": true}`)); err != nil {
			t.Fatal(err)
		}
		if err := bound.Complete(ctx, j.Lease(), nil); err != nil {
			t.Fatalf("repeating the settle: %v", err)
		}
		if err := bound.Fail(ctx, j.Lease(), drover.Failure{}); !errors.Is(err, drover.ErrLeaseLost) {
			t.Fatalf("a different settle after Complete: err = %v, want ErrLeaseLost", err)
		}
		want := drover.StateRunning
		if commit {
			want = drover.StateCompleted
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if got := getJob(t, c, sent.ID); got.State != want {
			t.Fatalf("commit %v: job is %s, want %s", commit, got.State, want)
		}
		if !commit {
			if err := c.Fail(ctx, j.Lease(), drover.Failure{Error: drover.ErrorJSON(errors.New("boom"))}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Every other operation runs through the same adapter: reads that decode intervals and
// enums, a batch, and a savepoint.
func TestClientInSQLTx(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	tx := beginSQL(t, sqlDB(t))
	bound := c.With(SQLTx(tx))
	cfg := QueueConfig{Lease: 45 * time.Second, TimeLimit: time.Hour, MaxRunning: 2, MaxRunningPerGroup: 1, RateLimit: 1, RatePeriod: time.Hour}
	if err := bound.DeclareQueue(ctx, "q", cfg); err != nil {
		t.Fatal(err)
	}
	q, err := bound.Queue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if q.Config.Lease != cfg.Lease || q.Config.TimeLimit != cfg.TimeLimit || q.Config.MaxRunning != 2 || q.Config.MaxRunningPerGroup != 1 ||
		q.Config.RateLimit != 1 || q.Config.RatePeriod != time.Hour {
		t.Fatalf("queue = %+v", q.Config)
	}
	sent, err := bound.Send(ctx, "q", 1, drover.Group("g"))
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := bound.Fetch(ctx, "q", 5)
	if err != nil || len(jobs) != 1 || jobs[0].ID != sent.ID || jobs[0].State != drover.StateRunning {
		t.Fatalf("fetched %+v, %v", jobs, err)
	}
	if got, err := bound.GetJob(ctx, sent.ID); err != nil || got.LeaseExpiresAt.Sub(got.AttemptedAt) != cfg.Lease {
		t.Fatalf("job = %+v, %v", got, err)
	}
	if _, err := bound.GetJob(ctx, jobs[0].Lease().ID); err != nil {
		t.Fatal(err)
	}
	if _, err := bound.Send(ctx, "q", 2); err != nil {
		t.Fatal(err)
	}
	if jobs, err := bound.Fetch(ctx, "q", 5); err != nil || len(jobs) != 0 {
		t.Fatalf("fetched %d jobs past the rate, %v", len(jobs), err)
	}
	if _, err := c.GetJob(ctx, sent.ID); !errors.Is(err, drover.ErrJobNotFound) {
		t.Fatalf("a job sent in an open transaction is visible outside it: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := getJob(t, c, sent.ID); got.State != drover.StateRunning {
		t.Fatalf("after commit: %s", got.State)
	}
}

// Every read decodes through database/sql to what it decodes to over pgx.
func TestSQLTxReadsMatchPgx(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{
		MaxAttempts: 1, RetryDelay: 3*time.Second + 1500*time.Microsecond, RetryDelayMax: 49 * time.Hour,
		Lease: 36*time.Hour + time.Microsecond, TimeLimit: 400 * 24 * time.Hour, Retention: -1,
		DeadLetter: "dead", MaxRunning: 3, MaxRunningPerGroup: 2, RateLimit: 50, RatePeriod: 90 * time.Minute,
	})
	failed := send(t, c, "q", map[string]string{"a": "bé"}, drover.UniqueWhileQueued("k"))
	j := fetchOne(t, c, "q")
	if err := c.Fail(ctx, j.Lease(), drover.Failure{Error: drover.ErrorJSON(errors.New("boom"))}); err != nil {
		t.Fatal(err)
	}
	pending := send(t, c, "q", nil, drover.DependsOn(send(t, c, "q", nil).ID))
	if err := c.PutSchedule(ctx, Schedule{Name: "s", Queue: "q", Cron: "*/5 * * * *", Data: json.RawMessage(`{"x": 1}`)}); err != nil {
		t.Fatal(err)
	}
	if err := NewSupervisor(c, SupervisorConfig{}).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}

	bound := c.With(SQLTx(beginSQL(t, sqlDB(t))))
	for name, read := range map[string]func(*Client) (any, error){
		"Queue":     func(c *Client) (any, error) { return c.Queue(ctx, "q") },
		"Queues":    func(c *Client) (any, error) { return c.Queues(ctx) },
		"GetJob":    func(c *Client) (any, error) { return c.GetJob(ctx, failed.ID) },
		"JobsByKey": func(c *Client) (any, error) { return c.JobsByKey(ctx, "q", "k") },
		"Schedules": func(c *Client) (any, error) { return c.Schedules(ctx) },
		"Depth":     func(c *Client) (any, error) { return c.Depth(ctx, "q") },
		"Failed":    func(c *Client) (any, error) { return c.ListJobs(ctx, "q", drover.StateFailed, ListOptions{}) },
		"Dead":      func(c *Client) (any, error) { return c.ListJobs(ctx, "dead", drover.StateAvailable, ListOptions{}) },
		"Pending":   func(c *Client) (any, error) { return c.ListJobs(ctx, "q", drover.StatePending, ListOptions{}) },
		"Waiting":   func(c *Client) (any, error) { return c.GetJob(ctx, pending.ID) },
		"Health":    func(c *Client) (any, error) { return c.Health(ctx) },
	} {
		viaPgx, err := read(c)
		if err != nil {
			t.Fatalf("%s over pgx: %v", name, err)
		}
		viaSQL, err := read(bound)
		if err != nil {
			t.Fatalf("%s over database/sql: %v", name, err)
		}
		want, _ := json.Marshal(viaPgx)
		got, _ := json.Marshal(viaSQL)
		if string(got) != string(want) {
			t.Errorf("%s:\nover database/sql %s\nover pgx          %s", name, got, want)
		}
	}
}

// A step that fails inside its savepoint leaves the transaction usable.
func TestSQLTxSavepointRollsBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{DeadLetter: "dead"})
	tx := beginSQL(t, sqlDB(t))
	bound := c.With(SQLTx(tx))
	if err := bound.DeleteQueue(ctx, "dead"); !errors.Is(err, ErrQueueInUse) {
		t.Fatalf("deleting a dead-letter queue: err = %v, want ErrQueueInUse", err)
	}
	sent, err := bound.Send(ctx, "q", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	getJob(t, c, sent.ID)
}

func TestDependenciesInSQLTx(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "parts", QueueConfig{})
	declare(t, c, "report", QueueConfig{})
	db := sqlDB(t)

	tx := beginSQL(t, db)
	bound := c.With(SQLTx(tx))
	part, err := bound.Send(t.Context(), "parts", "a")
	if err != nil {
		t.Fatal(err)
	}
	report, err := bound.Send(t.Context(), "report", "r", drover.DependsOn(part.ID))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, report.ID, drover.StatePending)

	j := fetchOne(t, c, "parts")
	tx = beginSQL(t, db)
	if err := c.With(SQLTx(tx)).Complete(t.Context(), j.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, report.ID, drover.StatePending)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, report.ID, drover.StateAvailable)
}
