package droverpg

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/pgtest"
)

// racer sends each of its first races batches as a statement that fails with code and
// message, as YugabyteDB fails a claim that races another transaction.
type racer struct {
	schema        string
	code, message string
	races         int
	sent          int
	// onRace, if set, is called as each race is sent.
	onRace func()
}

func (r *racer) sendBatch(ctx context.Context, db DB, b *pgx.Batch) pgx.BatchResults {
	r.sent++
	if r.sent > r.races {
		return db.SendBatch(ctx, b)
	}
	if r.onRace != nil {
		r.onRace()
	}
	var failing pgx.Batch
	failing.Queue("SELECT "+r.schema+".raise($1, $2)", r.code, r.message)
	return db.SendBatch(ctx, &failing)
}

type racingDB struct {
	DB
	r *racer
}

func (d racingDB) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return d.r.sendBatch(ctx, d.DB, b)
}

type racingTx struct {
	pgx.Tx
	r *racer
}

func (t racingTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return t.r.sendBatch(ctx, t.Tx, b)
}

// newRacer creates raise(code, message) in the client's schema, for the racer to call.
func newRacer(t *testing.T, c *Client, code, message string, races int) *racer {
	t.Helper()
	_, err := pool(t).Exec(t.Context(), `CREATE FUNCTION `+c.Schema()+`.raise(code text, message text)
		RETURNS void LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION USING ERRCODE = code, MESSAGE = message;
		END
		$$`)
	if err != nil {
		t.Fatal(err)
	}
	return &racer{schema: c.Schema(), code: code, message: message, races: races}
}

func TestFetchRetriesARace(t *testing.T) {
	t.Parallel()
	const restart = "Commit of transaction that requires restart is not allowed"
	for _, tc := range []struct {
		name          string
		retries       int
		code, message string
		races         int
		wantSent      int
		wantErr       bool
	}{
		{"serialization failure within the budget", 0, "40001", "raced", 3, 4, false},
		{"serialization failure past the budget", 0, "40001", "raced", 11, 11, true},
		{"YugabyteDB's restart at commit", 0, "XX000", restart, 1, 2, false},
		{"a configured budget", 5, "40001", "raced", 5, 6, false},
		{"retries turned off", -1, "40001", "raced", 1, 1, true},
		{"another internal error", 0, "XX000", "something else", 1, 1, true},
		{"deadlock", 0, "40P01", "deadlock", 1, 2, false},
		{"another error", 0, "57014", "canceling statement", 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _ := newClient(t, Config{FetchRetries: tc.retries})
			declare(t, c, "q", QueueConfig{MaxRunning: 1})
			send(t, c, "q", 1)
			r := newRacer(t, c, tc.code, tc.message, tc.races)
			jobs, err := c.With(racingDB{pool(t), r}).Fetch(t.Context(), "q", 1)
			if r.sent != tc.wantSent {
				t.Errorf("sent the claim %d times, want %d", r.sent, tc.wantSent)
			}
			if tc.wantErr {
				if pgCode(err) != tc.code {
					t.Fatalf("err = %v, want SQLSTATE %s", err, tc.code)
				}
				return
			}
			if err != nil || len(jobs) != 1 {
				t.Fatalf("fetched %d jobs, err %v; want 1", len(jobs), err)
			}
		})
	}
}

// A race inside the caller's transaction aborts it, so Fetch must return the race rather
// than send the claim again and report the aborted transaction.
func TestFetchInTransactionDoesNotRetry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	r := newRacer(t, c, "40001", "raced", 1)
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	_, err = c.With(racingTx{tx, r}).Fetch(ctx, "q", 1)
	if pgCode(err) != "40001" || r.sent != 1 {
		t.Fatalf("err = %v after %d sends, want SQLSTATE 40001 after 1", err, r.sent)
	}
}

// A connection on which the caller began a transaction by hand is not a pgx.Tx, so Fetch
// sends the claim again; the resend's 25P02 must not hide the race.
func TestFetchInHandBegunTransactionReportsTheRace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	r := newRacer(t, c, "40001", "raced", 1)
	conn, err := pool(t).Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(context.WithoutCancel(ctx), "ROLLBACK")
	if _, err := c.With(racingDB{conn, r}).Fetch(ctx, "q", 1); pgCode(err) != "40001" {
		t.Fatalf("err = %v, want SQLSTATE 40001", err)
	}
}

// Fetches that race one another must not retry in lockstep, or they race again.
func TestFetchWaitsBeforeEachRetry(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	r := newRacer(t, c, "40001", "raced", 3)
	var waits []int
	c.retryWait = func(retry int) time.Duration {
		if retry != r.sent-1 {
			t.Errorf("waited before retry %d after %d sends", retry, r.sent)
		}
		waits = append(waits, retry)
		return time.Millisecond
	}
	if _, err := c.With(racingDB{pool(t), r}).Fetch(t.Context(), "q", 1); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(waits, []int{0, 1, 2}) {
		t.Errorf("waited before retries %v, want [0 1 2]", waits)
	}
}

func TestFetchRetryWaitIsJitteredAndBounded(t *testing.T) {
	t.Parallel()
	for retry := range 12 {
		limit := min(raceRetryBase<<retry, raceRetryCap)
		var longest time.Duration
		for range 1000 {
			d := raceRetryWait(retry)
			if d < 0 || d > limit {
				t.Fatalf("retry %d waited %v, want within [0, %v]", retry, d, limit)
			}
			longest = max(longest, d)
		}
		if longest < limit/2 {
			t.Errorf("retry %d waited at most %v of up to %v: not spread", retry, longest, limit)
		}
	}
}

// A fetch cancelled while it waits to retry returns at once.
func TestFetchStopsWaitingWhenCancelled(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	r := newRacer(t, c, "40001", "raced", 5)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c.retryWait = func(int) time.Duration {
		cancel()
		return time.Hour
	}
	if _, err := c.With(racingDB{pool(t), r}).Fetch(ctx, "q", 1); err == nil || r.sent != 1 {
		t.Fatalf("err = %v after %d sends, want an error after 1", err, r.sent)
	}
}

func TestFetchStopsRetryingWhenCancelled(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	r := newRacer(t, c, "40001", "raced", 5)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.onRace = cancel
	if _, err := c.With(racingDB{pool(t), r}).Fetch(ctx, "q", 1); err == nil || r.sent != 1 {
		t.Fatalf("err = %v after %d sends, want an error after 1", err, r.sent)
	}
}

// YugabyteDB reports some races only when the claim's transaction commits. A deferred
// trigger raises the same error at commit here, for the claim's first attempts.
func TestFetchRetriesARaceAtCommit(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "has no constraint triggers")
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	sent := send(t, c, "q", 1)
	raceAtCommit(t, c, 2)
	jobs, err := c.Fetch(ctx, "q", 1)
	if err != nil || len(jobs) != 1 || jobs[0].ID != sent.ID || jobs[0].Attempt != 1 {
		t.Fatalf("fetched %+v, err %v; want the job at its first attempt", jobs, err)
	}
}

// raceAtCommit makes the next commits of transactions that update a job fail as YugabyteDB
// fails one that raced another, with a deferred trigger.
func raceAtCommit(t *testing.T, c *Client, commits int) {
	t.Helper()
	schema := c.Schema()
	for _, stmt := range []string{
		"CREATE SEQUENCE " + schema + ".commits",
		`CREATE FUNCTION ` + schema + `.race_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('` + schema + `.commits') <= ` + strconv.Itoa(commits) + ` THEN
				RAISE EXCEPTION USING ERRCODE = 'XX000',
					MESSAGE = 'Commit of transaction that requires restart is not allowed';
			END IF;
			RETURN NULL;
		END
		$$`,
		"CREATE CONSTRAINT TRIGGER race_at_commit AFTER UPDATE ON " + schema + ".job " +
			"DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION " + schema + ".race_at_commit()",
	} {
		if _, err := pool(t).Exec(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
}

// A settle on a connection where the caller began a transaction by hand must not be sent
// again: Fail and Cancel open their own transaction, whose rollback after the race ends the
// caller's, so a retry would settle outside it.
func TestSettleInHandBegunTransactionIsNotRetried(t *testing.T) {
	t.Parallel()
	for name, settle := range map[string]func(context.Context, *Client, drover.Lease) error{
		"complete": func(ctx context.Context, c *Client, l drover.Lease) error { return c.Complete(ctx, l, nil) },
		"fail":     func(ctx context.Context, c *Client, l drover.Lease) error { return c.Fail(ctx, l, drover.Failure{}) },
		"release":  func(ctx context.Context, c *Client, l drover.Lease) error { return c.Release(ctx, l, 0) },
		"cancel":   func(ctx context.Context, c *Client, l drover.Lease) error { return c.Cancel(ctx, l, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, _ := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{})
			sent := send(t, c, "q", 1)
			jobs, err := c.Fetch(ctx, "q", 1)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("fetched %d jobs, err %v", len(jobs), err)
			}
			schema := c.Schema()
			for _, stmt := range []string{
				"CREATE SEQUENCE " + schema + ".updates",
				`CREATE FUNCTION ` + schema + `.race_once() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					IF nextval('` + schema + `.updates') = 1 THEN
						RAISE EXCEPTION USING ERRCODE = '40001', MESSAGE = 'raced';
					END IF;
					RETURN NEW;
				END
				$$`,
				"CREATE TRIGGER race_once BEFORE UPDATE ON " + schema + ".job FOR EACH ROW EXECUTE FUNCTION " + schema + ".race_once()",
			} {
				if _, err := pool(t).Exec(ctx, stmt); err != nil {
					t.Fatal(err)
				}
			}
			conn, err := pool(t).Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
				t.Fatal(err)
			}
			err = settle(ctx, c.With(conn), jobs[0].Lease())
			if _, rbErr := conn.Exec(context.WithoutCancel(ctx), "ROLLBACK"); rbErr != nil {
				t.Fatal(rbErr)
			}
			if pgCode(err) != "40001" {
				t.Errorf("err = %v, want SQLSTATE 40001", err)
			}
			if j, err := c.GetJob(ctx, sent.ID); err != nil || j.State != drover.StateRunning {
				t.Errorf("job %+v, err %v; want it still running once the caller rolled back", j, err)
			}
		})
	}
}

// A settle that races another transaction is sent again, as a fetch is: otherwise a job
// whose handler succeeded stays running until its lease runs out, and runs again.
func TestSettleRetriesARace(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "has no constraint triggers")
	for name, tc := range map[string]struct {
		settle func(context.Context, *Client, drover.Lease) error
		want   drover.State
	}{
		"complete": {func(ctx context.Context, c *Client, l drover.Lease) error { return c.Complete(ctx, l, nil) }, drover.StateCompleted},
		"fail": {func(ctx context.Context, c *Client, l drover.Lease) error {
			return c.Fail(ctx, l, drover.Failure{Error: json.RawMessage(`"no"`), RetryAfter: time.Hour})
		}, drover.StateScheduled},
		"release": {func(ctx context.Context, c *Client, l drover.Lease) error { return c.Release(ctx, l, time.Hour) }, drover.StateScheduled},
		"cancel":  {func(ctx context.Context, c *Client, l drover.Lease) error { return c.Cancel(ctx, l, nil) }, drover.StateCancelled},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, _ := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{})
			sent := send(t, c, "q", 1)
			jobs, err := c.Fetch(ctx, "q", 1)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("fetched %d jobs, err %v", len(jobs), err)
			}
			raceAtCommit(t, c, 2)
			if err := tc.settle(ctx, c, jobs[0].Lease()); err != nil {
				t.Fatalf("settle: %v", err)
			}
			j, err := c.GetJob(ctx, sent.ID)
			if err != nil || j.State != tc.want {
				t.Fatalf("job %+v, err %v; want %s", j, err, tc.want)
			}
		})
	}
}

// A send can lose a deadlock to a settle that locks the same jobs the other way round, and
// is sent again as the settle is.
func TestSendRetriesARace(t *testing.T) {
	t.Parallel()
	pgtest.SkipOnYugabyte(t, "has no constraint triggers")
	for name, msgs := range map[string]func() []drover.Message{
		"independent": func() []drover.Message { return []drover.Message{{Queue: "q", Data: 1}} },
		"dependent within the batch": func() []drover.Message {
			a := uuid.NewV7()
			return []drover.Message{
				{Queue: "q", Data: 1, Options: []drover.SendOption{drover.ID(a)}},
				{Queue: "q", Data: 2, Options: []drover.SendOption{drover.DependsOn(a)}},
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, _ := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{})
			schema := c.Schema()
			for _, stmt := range []string{
				"CREATE SEQUENCE " + schema + ".inserts",
				`CREATE FUNCTION ` + schema + `.deadlock_once() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					IF nextval('` + schema + `.inserts') = 1 THEN
						RAISE EXCEPTION USING ERRCODE = '40P01', MESSAGE = 'deadlock detected';
					END IF;
					RETURN NULL;
				END
				$$`,
				"CREATE CONSTRAINT TRIGGER deadlock_once AFTER INSERT ON " + schema + ".job " +
					"DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION " + schema + ".deadlock_once()",
			} {
				if _, err := pool(t).Exec(ctx, stmt); err != nil {
					t.Fatal(err)
				}
			}
			sent, err := c.SendMany(ctx, msgs()...)
			if err != nil {
				t.Fatalf("send: %v", err)
			}
			for _, s := range sent {
				if _, err := c.GetJob(ctx, s.ID); err != nil {
					t.Fatalf("job %s after the retry: %v", s.ID, err)
				}
			}
		})
	}
}
