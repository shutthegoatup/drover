package drover

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestWorkerOnPostgres(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{Now: time.Now})
	declare(t, c, "q", QueueConfig{})
	const jobs = 20
	msgs := make([]Message, jobs)
	for i := range msgs {
		msgs[i] = Message{Queue: "q", Data: i}
	}
	sent, err := c.SendMany(t.Context(), msgs...)
	if err != nil {
		t.Fatal(err)
	}

	handled := make(chan int, jobs)
	// The jobs can drain before the supervisor's first, cold pass ends, so the worker
	// stops only once a pass has finished.
	passed := make(chan struct{})
	var once sync.Once
	w := NewWorker(c, WorkerConfig{
		Logger:       c.logger,
		PollInterval: 10 * time.Millisecond,
		Supervisor: SupervisorConfig{OnPass: func(_ context.Context, p PassInfo) {
			if p.Err == nil {
				once.Do(func() { close(passed) })
			}
		}},
	})
	Work(w, "q", func(ctx context.Context, j *Job[int]) error {
		handled <- j.Data
		return SetOutput(ctx, j.Data*2)
	}, Concurrency(4))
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
		if j := getJob(t, c, s.ID); j.State != StateCompleted || j.Output == nil {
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
