package droverpg

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
)

func TestQueueDefaults(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{QueueDefaults: QueueConfig{
		MaxAttempts: 2, Lease: 2 * time.Minute, MaxRunningPerGroup: 3, RatePeriod: time.Second,
	}})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{Lease: 30 * time.Second, Backoff: Constant, DeadLetter: "dead", MaxRunning: 4, RateLimit: 10})
	q, err := c.Queue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	want := QueueConfig{
		MaxAttempts:        2,
		RetryDelay:         10 * time.Second,
		Backoff:            Constant,
		RetryDelayMax:      time.Hour,
		Lease:              30 * time.Second,
		TimeLimit:          -1,
		Retention:          7 * 24 * time.Hour,
		DeadLetter:         "dead",
		MaxRunning:         4,
		MaxRunningPerGroup: 3,
		RateLimit:          10,
		RatePeriod:         time.Second,
	}
	if q.Config != want {
		t.Fatalf("config = %+v, want %+v", q.Config, want)
	}
}

func TestQueueConfigRejectsInt32Overflow(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("an int larger than int32 is not representable")
	}
	tooLarge64 := int64(math.MaxInt32) + 1
	tooLarge := int(tooLarge64)
	for _, tc := range []struct {
		name string
		cfg  QueueConfig
	}{
		{"MaxAttempts", QueueConfig{MaxAttempts: tooLarge}},
		{"MaxRunning", QueueConfig{MaxRunning: tooLarge}},
		{"MaxRunningPerGroup", QueueConfig{MaxRunningPerGroup: tooLarge}},
		{"RateLimit", QueueConfig{RateLimit: tooLarge, RatePeriod: time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.cfg.resolve(builtinQueueDefaults)
			if err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("resolve error = %v, want an error naming %s", err, tc.name)
			}
		})
	}
}

func TestQueueSettingsApplyToWaitingJobs(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Minute})
	send(t, c, "q", 1)
	declare(t, c, "q", QueueConfig{Lease: 5 * time.Minute})
	j := fetchOne(t, c, "q")
	if got := j.LeaseExpiresAt.Sub(j.AttemptedAt); got != 5*time.Minute {
		t.Fatalf("lease = %v, want the updated 5m", got)
	}
}

func TestQueues(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	for _, name := range []string{"b", "a", "c"} {
		declare(t, c, name, QueueConfig{})
	}
	qs, err := c.Queues(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(qs) != 3 || qs[0].Name != "a" || qs[1].Name != "b" || qs[2].Name != "c" {
		t.Fatalf("queues = %v", qs)
	}
}

func TestDeleteQueue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "dead", QueueConfig{})
	declare(t, c, "q", QueueConfig{DeadLetter: "dead"})
	sent := send(t, c, "q", 1)

	if err := c.DeleteQueue(ctx, "dead"); !errors.Is(err, ErrQueueInUse) {
		t.Fatalf("deleting a dead-letter queue in use: err = %v, want ErrQueueInUse", err)
	}
	if err := c.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetJob(ctx, sent.ID); !errors.Is(err, drover.ErrJobNotFound) {
		t.Fatalf("a deleted queue's job remains: %v", err)
	}
	if _, err := c.Queue(ctx, "q"); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Fatalf("Queue after delete: err = %v", err)
	}
	if err := c.DeleteQueue(ctx, "q"); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Fatalf("deleting twice: err = %v", err)
	}
}

func TestPauseQueue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxRunning: 5})
	declare(t, c, "other", QueueConfig{})
	send(t, c, "q", 1)
	running := fetchOne(t, c, "q")
	send(t, c, "q", 2)
	later := send(t, c, "q", 3, drover.After(time.Minute)).ID
	send(t, c, "other", 4)

	pausedAt := clock.Now()
	if err := c.PauseQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	if err := c.PauseQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	declare(t, c, "q", QueueConfig{})
	declare(t, c, "q", QueueConfig{MaxRunning: 5})
	q, err := c.Queue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if !q.PausedAt.Equal(pausedAt) {
		t.Fatalf("PausedAt = %v after pausing twice and redeclaring, want the first pause, %v", q.PausedAt, pausedAt)
	}
	if jobs := fetch(t, c, "q", 10); len(jobs) != 0 {
		t.Fatalf("fetched %d jobs from a paused queue", len(jobs))
	}
	fetchOne(t, c, "other")
	if sent := send(t, c, "q", 5); sent.Duplicate {
		t.Fatal("a send to a paused queue was not accepted")
	}
	if err := c.Complete(ctx, running.Lease(), nil); err != nil {
		t.Fatalf("a job running when its queue was paused could not settle: %v", err)
	}
	runOnce(t, NewSupervisor(c, SupervisorConfig{}))
	wantState(t, c, later, drover.StateAvailable)

	if err := c.ResumeQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if q, err := c.Queue(ctx, "q"); err != nil || !q.PausedAt.IsZero() {
		t.Fatalf("after resuming: %+v, %v", q, err)
	}
	if jobs := fetch(t, c, "q", 10); len(jobs) != 3 {
		t.Fatalf("fetched %d jobs from a resumed queue, want 3", len(jobs))
	}
	for _, op := range []func(context.Context, string) error{c.PauseQueue, c.ResumeQueue} {
		if err := op(ctx, "missing"); !errors.Is(err, drover.ErrQueueNotFound) {
			t.Errorf("on a missing queue: err = %v, want ErrQueueNotFound", err)
		}
	}
}

func TestDeclareQueueRejects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	tests := []struct {
		name  string
		queue string
		cfg   QueueConfig
		is    error
	}{
		{"empty name", "", QueueConfig{}, nil},
		{"dot name", ".", QueueConfig{}, nil},
		{"dot-dot name", "..", QueueConfig{}, nil},
		{"own dead letter", "q", QueueConfig{DeadLetter: "q"}, nil},
		{"missing dead letter", "q", QueueConfig{DeadLetter: "nope"}, drover.ErrQueueNotFound},
		{"negative attempts", "q", QueueConfig{MaxAttempts: -1}, nil},
		{"negative lease", "q", QueueConfig{Lease: -1}, nil},
		{"unknown backoff", "q", QueueConfig{Backoff: 9}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := c.DeclareQueue(ctx, tt.queue, tt.cfg)
			if err == nil || (tt.is != nil && !errors.Is(err, tt.is)) {
				t.Errorf("err = %v", err)
			}
		})
	}
}

func TestMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	if err := migrator(t, c).Migrate(ctx); err != nil {
		t.Fatalf("a second Migrate: %v", err)
	}
	p := pool(t)
	if _, err := p.Exec(ctx, "INSERT INTO "+c.Schema()+".migration (version) VALUES (998)"); err != nil {
		t.Fatal(err)
	}
	if err := migrator(t, c).Migrate(ctx); err != nil {
		t.Fatalf("Migrate on a newer, compatible schema: %v", err)
	}
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	fetchOne(t, c, "q")
	if err := migrator(t, c).MigrateTo(ctx, 1); !errors.Is(err, drovermigrate.ErrSchemaVersion) {
		t.Fatalf("MigrateTo from a version it does not know: err = %v, want drovermigrate.ErrSchemaVersion", err)
	}
	// A step several releases on can require a drover newer than this one without being the
	// latest: what counts is the greatest requirement of any step.
	known := knownVersions(t)
	if _, err := p.Exec(ctx, "INSERT INTO "+c.Schema()+".migration (version, requires) VALUES (999, $1)", known+1); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, "INSERT INTO "+c.Schema()+".migration (version) VALUES (1000)"); err != nil {
		t.Fatal(err)
	}
	err := migrator(t, c).Migrate(ctx)
	if !errors.Is(err, drovermigrate.ErrSchemaVersion) {
		t.Fatalf("Migrate on a schema that requires a newer drover: err = %v, want drovermigrate.ErrSchemaVersion", err)
	}
	if want := fmt.Sprintf("knows version %d;", known+1); !strings.Contains(err.Error(), want) {
		t.Fatalf("Migrate's error %q does not name the version it requires, %q", err, want)
	}
}

func TestMigrationsAppliedByHand(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := pool(t)
	c, _ := newClient(t, Config{})
	if _, err := p.Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	steps, err := migrator(t, c).Migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range steps {
		if _, err := p.Exec(ctx, m.SQL); err != nil {
			t.Fatalf("migration %d: %v", m.Version, err)
		}
	}
	var applied int
	if err := p.QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".migration").Scan(&applied); err != nil {
		t.Fatal(err)
	}
	if applied != len(steps) {
		t.Fatalf("%d versions recorded, want %d", applied, len(steps))
	}
	if err := migrator(t, c).Migrate(ctx); err != nil {
		t.Fatalf("Migrate after applying by hand: %v", err)
	}
	declare(t, c, "q", QueueConfig{})
	send(t, c, "q", 1)
	fetchOne(t, c, "q")
}

func TestMigrateRace(t *testing.T) {
	t.Parallel()
	p := pool(t)
	c, _ := newClient(t, Config{})
	if _, err := p.Exec(t.Context(), "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := migrator(t, c).Migrate(context.WithoutCancel(t.Context())); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	declare(t, c, "q", QueueConfig{})
}

func TestNewRejectsSchema(t *testing.T) {
	t.Parallel()
	var p *pgxpool.Pool
	for _, schema := range []string{`drover"; DROP TABLE x; --`, "Drover", "1drover", "a-b"} {
		if _, err := New(p, Config{Schema: schema}); err == nil {
			t.Errorf("schema %q was accepted", schema)
		}
	}
}
