package drover_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

type Thumbnail struct {
	Photo int `json:"photo"`
}

// Send a job, then lease and complete it by hand. A Worker does the leasing for you.
func Example() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	c, err := drover.New(pool, drover.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	if err := c.DeclareQueue(ctx, "thumbnails", drover.QueueConfig{Lease: 30 * time.Second}); err != nil {
		log.Fatal(err)
	}
	if _, err := c.Send(ctx, "thumbnails", Thumbnail{Photo: 42}); err != nil {
		log.Fatal(err)
	}

	jobs, err := c.Fetch(ctx, "thumbnails", 1)
	if err != nil {
		log.Fatal(err)
	}
	for _, j := range jobs {
		if err := c.Complete(ctx, j.Lease(), nil); errors.Is(err, drover.ErrLeaseLost) {
			log.Printf("job %s was claimed again before it finished", j.ID)
		}
	}
}

// A job sent through a client bound to a transaction exists only if the transaction
// commits, so it cannot outrun the rows it is about.
func ExampleClient_With() {
	ctx := context.Background()
	var (
		pool *pgxpool.Pool
		c    *drover.Client
	)

	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var photo int
		if err := tx.QueryRow(ctx, "INSERT INTO photo DEFAULT VALUES RETURNING id").Scan(&photo); err != nil {
			return err
		}
		_, err := c.With(tx).Send(ctx, "thumbnails", Thumbnail{Photo: photo})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_Send_options() {
	ctx := context.Background()
	var c *drover.Client

	// At most one job for the photo waits at a time; a second send is a duplicate.
	sent, err := c.Send(ctx, "thumbnails", Thumbnail{Photo: 42},
		drover.UniqueWhileQueued("photo:42"),
		drover.After(time.Minute),
		drover.Priority(10),
	)
	if err != nil {
		log.Fatal(err)
	}
	if sent.Duplicate {
		log.Print("already queued")
	}
}

// Fan-in: one job waits for several, and another reports on them whatever happens. In one
// SendMany, jobs given their ids up front can be depended on before they exist.
func ExampleDependsOn() {
	ctx := context.Background()
	var c *drover.Client

	a, b := uuid.NewV7(), uuid.NewV7()
	_, err := c.SendMany(ctx,
		drover.Message{Queue: "extract", Data: "a", Options: []drover.SendOption{drover.ID(a)}},
		drover.Message{Queue: "extract", Data: "b", Options: []drover.SendOption{drover.ID(b)}},
		drover.Message{Queue: "merge", Options: []drover.SendOption{drover.DependsOn(a, b)}},
		drover.Message{Queue: "report", Options: []drover.SendOption{drover.AfterFinished(a, b)}},
	)
	if errors.Is(err, drover.ErrJobNotFound) {
		log.Fatal("a job depended on does not exist")
	}
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_PutSchedule() {
	ctx := context.Background()
	var c *drover.Client

	err := c.PutSchedule(ctx, drover.Schedule{
		Name:     "nightly-report",
		Queue:    "reports",
		Cron:     "0 2 * * *",
		TimeZone: "Europe/London",
		Data:     []byte(`{"kind":"nightly"}`),
	})
	if err != nil {
		log.Fatal(err)
	}
}

// Print the schema's DDL, to apply with your own migration tooling instead of Migrate.
func ExampleClient_Migrations() {
	var c *drover.Client

	steps, err := c.Migrations()
	if err != nil {
		log.Fatal(err)
	}
	for _, m := range steps {
		fmt.Printf("-- drover migration %d\nBEGIN;\n%sCOMMIT;\n", m.Version, m.SQL)
	}
}

// Write drover's migrations for golang-migrate, into a directory of their own.
func ExampleMigrationFiles() {
	files, err := drover.MigrationFiles("drover", drover.MigrationFormatGolangMigrate)
	if err != nil {
		log.Fatal(err)
	}
	for _, f := range files[:4] {
		fmt.Println(f.Name)
	}
	// Output:
	// 000001_drover_init.up.sql
	// 000001_drover_init.down.sql
	// 000002_drover_requires.up.sql
	// 000002_drover_requires.down.sql
}

// A worker runs a handler for each job of its queues. Here it reaches its jobs through a
// drovertest.Memory; in production, pass a *drover.Client or a *droverhttp.Client.
func ExampleWorker() {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	m.Add("thumbnails", Thumbnail{Photo: 42})

	ctx, stop := context.WithCancel(context.Background())
	w := drover.NewWorker(m, drover.WorkerConfig{})
	drover.Work(w, "thumbnails", func(ctx context.Context, j *drover.Job[Thumbnail]) error {
		defer stop() // In production, cancel Run's context on SIGTERM instead.
		fmt.Println("resizing photo", j.Data.Photo)
		return nil
	}, drover.Concurrency(4))

	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}
	// Output: resizing photo 42
}

// What a handler returns decides what becomes of its job.
func ExampleDiscard() {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	id := m.Add("thumbnails", Thumbnail{Photo: 42})

	ctx, stop := context.WithCancel(context.Background())
	w := drover.NewWorker(m, drover.WorkerConfig{})
	drover.Work(w, "thumbnails", func(ctx context.Context, j *drover.Job[Thumbnail]) error {
		defer stop()
		err := errors.New("photo was deleted")
		switch {
		case j.Data.Photo == 42:
			return drover.Discard(err) // Never retry.
		case j.Attempt == 1:
			return drover.RetryAfter(time.Minute, err) // Retry, but not by the queue's backoff.
		case time.Now().Hour() < 6:
			return drover.Snooze(time.Hour) // Not now; this attempt does not count.
		}
		return err // Retry by the queue's settings.
	})
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}

	j := m.Job(id)
	fmt.Println(j.State, string(j.Error))
	// Output: cancelled {"message":"photo was deleted"}
}

// Middleware wraps every handler: the place for logging, and for continuing the trace that
// Config.Trace stored on the job when it was sent.
func ExampleMiddleware() {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	m.Add("thumbnails", Thumbnail{Photo: 42})

	ctx, stop := context.WithCancel(context.Background())
	logging := func(next drover.Handler) drover.Handler {
		return func(ctx context.Context, j *drover.RawJob) error {
			// j.Trace holds what Config.Trace returned when the job was sent.
			err := next(ctx, j)
			fmt.Printf("queue=%s attempt=%d error=%v\n", j.Queue, j.Attempt, err)
			return err
		}
	}
	w := drover.NewWorker(m, drover.WorkerConfig{Middleware: []drover.Middleware{logging}})
	w.Handle("thumbnails", func(context.Context, *drover.RawJob) error {
		defer stop()
		return nil
	})
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}
	// Output: queue=thumbnails attempt=1 error=<nil>
}

// Hooks report what the worker does around its handlers, for metrics. They are called
// from several goroutines at once, so count with something safe for that.
func ExampleWorkerHooks() {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	m.Add("thumbnails", Thumbnail{Photo: 42})

	ctx, stop := context.WithCancel(context.Background())
	w := drover.NewWorker(m, drover.WorkerConfig{Hooks: drover.WorkerHooks{
		Settled: func(_ context.Context, s drover.SettleInfo) {
			// Count by s.Job.Queue and s.Outcome; observe s.Ran in a histogram.
			fmt.Println(s.Job.Queue, s.Outcome)
			stop()
		},
	}})
	w.Handle("thumbnails", func(context.Context, *drover.RawJob) error { return nil })
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}
	// Output: thumbnails completed
}

// SetProgress reports how far a long job has got; SetOutput stores its result.
func ExampleSetProgress() {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	id := m.Add("exports", 3)

	ctx, stop := context.WithCancel(context.Background())
	w := drover.NewWorker(m, drover.WorkerConfig{})
	drover.Work(w, "exports", func(ctx context.Context, j *drover.Job[int]) error {
		defer stop()
		for page := range j.Data {
			if err := drover.SetProgress(ctx, map[string]int{"page": page + 1}); err != nil {
				return err
			}
		}
		return drover.SetOutput(ctx, map[string]int{"pages": j.Data})
	})
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}

	fmt.Println(string(m.Job(id).Output))
	// Output: {"pages":3}
}

// Run a supervisor on its own when no worker on a *drover.Client does, as when every
// worker leases over HTTP.
func ExampleSupervisor() {
	ctx := context.Background()
	var c *drover.Client

	s := drover.NewSupervisor(c, drover.SupervisorConfig{
		OnPass: func(_ context.Context, p drover.PassInfo) {
			// Count p.Rows by p.Pass; alert on p.Err.
		},
	})
	if err := s.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
