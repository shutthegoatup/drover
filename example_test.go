package drover_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverpg"
	"github.com/shutthegoatup/drover/drovertest"
)

type Thumbnail struct {
	Photo int `json:"photo"`
}

// A worker runs a handler for each job of its queues. Here it reaches its jobs through a
// drovertest.Memory; in production, pass a *droverpg.Client or a *droverhttp.Client.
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

// Fan-in: one job waits for several, and another reports on them whatever happens. In one
// SendMany, jobs given their ids up front can be depended on before they exist.
func ExampleDependsOn() {
	ctx := context.Background()
	var c *droverpg.Client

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
