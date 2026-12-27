package droverpg

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/shutthegoatup/drover"
)

func TestHistoryRecordsEachAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{MaxAttempts: 10, RetryDelay: -1, Lease: time.Minute, History: true})
	declare(t, c, "plain", QueueConfig{})
	id := send(t, c, "q", 1).ID

	steps := []struct {
		outcome drover.Outcome
		error   string
		settle  func(*drover.RawJob) error
	}{
		{drover.OutcomeFailed, `{"n": 1}`, func(j *drover.RawJob) error {
			return c.Fail(ctx, j.Lease(), drover.Failure{Error: json.RawMessage(`{"n": 1}`)})
		}},
		{drover.OutcomeExpired, `{"message": "lease expired"}`, func(*drover.RawJob) error {
			clock.Advance(2 * time.Minute)
			return NewSupervisor(c, SupervisorConfig{}).RunOnce(ctx)
		}},
		{drover.OutcomeReleased, "", func(j *drover.RawJob) error { return c.Release(ctx, j.Lease(), 0) }},
		{drover.OutcomeCompleted, "", func(j *drover.RawJob) error {
			if err := c.Complete(ctx, j.Lease(), nil); err != nil {
				return err
			}
			return c.Complete(ctx, j.Lease(), nil)
		}},
	}
	starts := make([]time.Time, len(steps))
	for i, s := range steps {
		jobs, err := c.Fetch(drover.WithWorkerID(ctx, "w"), "q", 1)
		if err != nil || len(jobs) != 1 {
			t.Fatalf("step %d: fetched %d jobs, %v", i, len(jobs), err)
		}
		starts[i] = clock.Now()
		clock.Advance(time.Second)
		if err := s.settle(jobs[0]); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	got, err := c.Attempts(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(steps) {
		t.Fatalf("%d attempts recorded, want %d: %+v", len(got), len(steps), got)
	}
	for i, a := range got {
		s := steps[i]
		if a.Attempt != i+1 || a.Outcome != s.outcome || a.Worker != "w" || !a.StartedAt.Equal(starts[i]) || !a.EndedAt.After(a.StartedAt) {
			t.Errorf("attempt %d = %+v, want attempt %d %s by w started %v", i, a, i+1, s.outcome, starts[i])
		}
		if string(a.Error) != s.error {
			t.Errorf("attempt %d error %s, want %q", i, a.Error, s.error)
		}
	}

	ended := func(queue, name string, end func(*drover.RawJob) error, want ...drover.Outcome) {
		t.Helper()
		j := fetchOne(t, c, queue)
		if err := end(j); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, err := c.Attempts(ctx, j.ID)
		if err != nil || len(got) != len(want) || len(want) == 1 && got[0].Outcome != want[0] {
			t.Errorf("%s: recorded %+v, %v; want %v", name, got, err, want)
		}
	}
	send(t, c, "q", 2)
	ended("q", "cancelled lease", func(j *drover.RawJob) error {
		return c.Cancel(ctx, j.Lease(), json.RawMessage(`{"why": "no"}`))
	}, drover.OutcomeCancelled)
	send(t, c, "q", 3)
	ended("q", "cancelled by id", func(j *drover.RawJob) error { _, err := c.CancelJob(ctx, j.ID); return err }, drover.OutcomeCancelled)
	send(t, c, "q", 4)
	ended("q", "completed by id", func(j *drover.RawJob) error { _, err := c.CompleteJob(ctx, j.ID, nil); return err }, drover.OutcomeCompleted)

	pending := send(t, c, "q", 5).ID
	if j, err := c.CancelJob(ctx, pending); err != nil || j.State != drover.StateCancelled {
		t.Fatalf("cancelling a job not yet run: %+v, %v", j, err)
	}
	if got, err := c.Attempts(ctx, pending); err != nil || len(got) != 0 {
		t.Errorf("a job never run recorded %+v, %v", got, err)
	}

	for i := range 3 {
		send(t, c, "plain", i)
	}
	ended("plain", "completed without history", func(j *drover.RawJob) error { return c.Complete(ctx, j.Lease(), nil) })
	ended("plain", "cancelled without history", func(j *drover.RawJob) error { _, err := c.CancelJob(ctx, j.ID); return err })
	ended("plain", "failed without history", func(j *drover.RawJob) error { return c.Fail(ctx, j.Lease(), drover.Failure{}) })

	send(t, c, "plain", 3)
	orphan := fetchOne(t, c, "plain")
	if _, err := pool(t).Exec(ctx, "DELETE FROM "+c.Schema()+".queue WHERE name = 'plain'"); err != nil {
		t.Fatal(err)
	}
	if err := c.Complete(ctx, orphan.Lease(), nil); err != nil {
		t.Errorf("completing a job whose queue is gone: %v", err)
	}

	if err := c.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Attempts(ctx, id); err != nil || len(got) != 0 {
		t.Errorf("attempts outlived their job: %+v, %v", got, err)
	}
}
