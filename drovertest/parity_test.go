package drovertest_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

type backend interface {
	drover.Transport
	Send(ctx context.Context, queue string, data any, opts ...drover.SendOption) (drover.Sent, error)
	SendMany(ctx context.Context, msgs ...drover.Message) ([]drover.Sent, error)
	GetJob(ctx context.Context, id uuid.UUID) (*drover.RawJob, error)
}

var parityQueues = []string{"a", "b", "f1", "f2", "f", "batch", "gen"}

// TestMemoryMatchesClient runs the same sends on Postgres and on Memory, and requires the
// same results from each: what each send reported, and each job's state and error.
func TestMemoryMatchesClient(t *testing.T) {
	url := os.Getenv("DROVER_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("DROVER_TEST_DATABASE_URL is not set")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema := fmt.Sprintf("drovertest_test_%x", rand.Uint64())
	c, err := drover.New(pool, drover.Config{Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, q := range parityQueues {
		if err := c.DeclareQueue(ctx, q, drover.QueueConfig{MaxAttempts: 1}); err != nil {
			t.Fatal(err)
		}
	}
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: parityQueues})

	ids := make([]uuid.UUID, 12)
	for i := range ids {
		ids[i] = uuid.NewV7()
	}
	pg, mem := scenario(t, c, ids), scenario(t, m, ids)
	if len(pg) != len(mem) {
		t.Fatalf("Postgres recorded %d results, Memory %d", len(pg), len(mem))
	}
	for i := range pg {
		if pg[i] != mem[i] {
			t.Errorf("result %d: Postgres %s, Memory %s", i, pg[i], mem[i])
		}
	}
}

// scenario sends the same jobs, with the same ids, to b, and records what happened.
func scenario(t *testing.T, b backend, ids []uuid.UUID) []string {
	ctx := t.Context()
	var out []string
	record := func(sent ...drover.Sent) {
		for _, s := range sent {
			out = append(out, fmt.Sprintf("sent %s duplicate %v", s.ID, s.Duplicate))
		}
	}
	send := func(queue string, opts ...drover.SendOption) {
		t.Helper()
		s, err := b.Send(ctx, queue, 1, opts...)
		if err != nil {
			t.Fatal(err)
		}
		record(s)
	}
	fail := func(queue string) {
		t.Helper()
		jobs, err := b.Fetch(drover.WithWorkerID(ctx, "w-"+queue), queue, 1)
		if err != nil || len(jobs) != 1 {
			t.Fatalf("fetched %d jobs from %q, %v", len(jobs), queue, err)
		}
		if err := b.Fail(ctx, jobs[0].Lease(), drover.Failure{}); err != nil {
			t.Fatal(err)
		}
	}
	msg := func(queue string, opts ...drover.SendOption) drover.Message {
		return drover.Message{Queue: queue, Data: 1, Options: opts}
	}

	// An id taken in another queue gives way to the key's holder.
	send("a", drover.ID(ids[0]), drover.UniqueWhileQueued("k"))
	send("b", drover.ID(ids[1]))
	send("a", drover.ID(ids[1]), drover.UniqueWhileQueued("k"))
	send("a", drover.ID(ids[1]), drover.Debounce("d"))

	// Jobs that need failed ones, some of them waiting for others of their batch.
	send("f1", drover.ID(ids[2]))
	send("f2", drover.ID(ids[3]))
	fail("f1")
	fail("f2")
	sent, err := b.SendMany(ctx,
		msg("batch", drover.ID(ids[4]), drover.DependsOn(ids[2])),
		msg("batch", drover.ID(ids[5]), drover.DependsOn(ids[4], ids[3])),
	)
	if err != nil {
		t.Fatal(err)
	}
	record(sent...)

	// Two of a batch cancelled at once: the job needing both names the lower id.
	send("f", drover.ID(ids[6]))
	fail("f")
	lo, hi := ids[7], ids[8]
	if bytes.Compare(lo[:], hi[:]) > 0 {
		lo, hi = hi, lo
	}
	sent, err = b.SendMany(ctx,
		msg("gen", drover.ID(hi), drover.DependsOn(ids[6])),
		msg("gen", drover.ID(lo), drover.DependsOn(ids[6])),
		msg("gen", drover.ID(ids[9]), drover.DependsOn(hi, lo)),
		msg("gen", drover.ID(ids[10]), drover.AfterFinished(hi, lo), drover.After(time.Hour)),
	)
	if err != nil {
		t.Fatal(err)
	}
	record(sent...)

	// A batch that sends a failed job's id again, beside a job needing it: the id is a
	// duplicate, so the job needs the failed one, and is cancelled.
	sent, err = b.SendMany(ctx,
		msg("batch", drover.ID(ids[2])),
		msg("batch", drover.ID(ids[11]), drover.DependsOn(ids[2])),
	)
	if err != nil {
		t.Fatal(err)
	}
	record(sent...)

	for _, id := range ids {
		j, err := b.GetJob(ctx, id)
		if err != nil {
			out = append(out, fmt.Sprintf("job %s: %v", id, err != nil))
			continue
		}
		var attempts []int
		for _, e := range j.Errors {
			attempts = append(attempts, e.Attempt)
			out = append(out, fmt.Sprintf("job %s attempt %d by %s failed with %s", id, e.Attempt, e.Worker, e.Error))
		}
		out = append(out, fmt.Sprintf("job %s %s %s by %q error %s failed attempts %v", id, j.Queue, j.State, j.AttemptedBy, j.Error, attempts))
	}
	return out
}
