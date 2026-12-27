package droverpg

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/drover"
)

func TestWorkerOnPostgres(t *testing.T) {
	t.Parallel()
	// The jobs can drain before the supervisor's first, cold pass ends, so the worker
	// stops only once a pass has finished.
	passed := make(chan struct{})
	var once sync.Once
	c, _ := newClient(t, Config{Now: time.Now, Supervisor: SupervisorConfig{OnPass: func(_ context.Context, p PassInfo) {
		if p.Err == nil {
			once.Do(func() { close(passed) })
		}
	}}})
	declare(t, c, "q", QueueConfig{})
	const jobs = 20
	msgs := make([]drover.Message, jobs)
	for i := range msgs {
		msgs[i] = drover.Message{Queue: "q", Data: i}
	}
	sent, err := c.SendMany(t.Context(), msgs...)
	if err != nil {
		t.Fatal(err)
	}

	handled := make(chan int, jobs)
	w := drover.NewWorker(c, drover.WorkerConfig{
		Logger:       c.logger,
		PollInterval: 10 * time.Millisecond,
	})
	drover.Work(w, "q", func(ctx context.Context, j *drover.Job[int]) error {
		handled <- j.Data
		return drover.SetOutput(ctx, j.Data*2)
	}, drover.Concurrency(4))
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	for range jobs {
		<-handled
	}
	<-passed
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, s := range sent {
		if j := getJob(t, c, s.ID); j.State != drover.StateCompleted || j.Output == nil {
			t.Errorf("job %s: %s, output %s", s.ID, j.State, j.Output)
		}
	}
	health, err := c.Health(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(health) == 0 {
		t.Error("the worker's supervisor never ran")
	}
}
