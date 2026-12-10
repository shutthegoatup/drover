package drover

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

// racer sends each of its first races batches as a statement that fails with code and
// message, as YugabyteDB fails a claim that races another transaction.
type racer struct {
	schema        string
	code, message string
	races         int
	sent          int
}

func (r *racer) sendBatch(ctx context.Context, db DB, b *pgx.Batch) pgx.BatchResults {
	r.sent++
	if r.sent > r.races {
		return db.SendBatch(ctx, b)
	}
	var raced pgx.Batch
	raced.Queue("SELECT "+r.schema+".raise($1, $2)", r.code, r.message)
	return db.SendBatch(ctx, &raced)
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
		{"another error", 0, "40P01", "deadlock", 1, 1, true},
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
