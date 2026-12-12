package drovertest_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

type email struct {
	To string `json:"to"`
}

func TestPerformCompletes(t *testing.T) {
	var logs bytes.Buffer
	m := drovertest.NewMemory(drovertest.MemoryConfig{
		Worker: drover.WorkerConfig{ID: "w1", JobLogger: slog.New(slog.NewTextHandler(&logs, nil))},
	})
	var got *drover.Job[email]
	p, err := drovertest.Perform(t.Context(), m, "emails", func(ctx context.Context, j *drover.Job[email]) error {
		got = j
		drover.Logger(ctx).InfoContext(ctx, "sending")
		if err := drover.SetProgress(ctx, 50); err != nil {
			return err
		}
		return drover.SetOutput(ctx, map[string]string{"sent": j.Data.To})
	}, email{To: "a@example.com"}, drover.Priority(2), drover.Tags("welcome"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Data.To != "a@example.com" || got.Priority != 2 || got.Attempt != 1 || got.AttemptedBy != "w1" || !slices.Equal(got.Tags, []string{"welcome"}) {
		t.Errorf("handler got %+v", got)
	}
	if p.Outcome != drover.OutcomeCompleted || p.Err != nil || string(p.Output) != `{"sent":"a@example.com"}` {
		t.Errorf("performed = %+v", p)
	}
	if p.Job.State != drover.StateCompleted || p.Job.ID != got.ID {
		t.Errorf("job = %+v, want it completed", p.Job)
	}
	if !strings.Contains(logs.String(), "job.id="+got.ID.String()) {
		t.Errorf("log = %q, want it tagged with the job", logs.String())
	}
}

func TestPerformSettles(t *testing.T) {
	fail := errors.New("boom")
	for _, tc := range []struct {
		name    string
		err     error
		outcome drover.Outcome
		state   drover.State
	}{
		{"error", fail, drover.OutcomeFailed, drover.StateFailed},
		{"retry after", drover.RetryAfter(time.Minute, fail), drover.OutcomeFailed, drover.StateFailed},
		{"snooze", drover.Snooze(time.Minute), drover.OutcomeReleased, drover.StateScheduled},
		{"discard", drover.Discard(fail), drover.OutcomeCancelled, drover.StateCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := drovertest.NewMemory(drovertest.MemoryConfig{})
			p, err := drovertest.Perform(t.Context(), m, "q", func(context.Context, *drover.RawJob) error {
				return tc.err
			}, 1)
			if err != nil {
				t.Fatal(err)
			}
			if p.Outcome != tc.outcome || !errors.Is(p.Err, tc.err) || p.Job.State != tc.state || p.Output != nil {
				t.Errorf("performed = %+v, job %+v; want %s, %s", p, p.Job, tc.outcome, tc.state)
			}
		})
	}
}

func TestPerformRunsOnlyItsJob(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	other := send(t, m, "q", "other")
	p, err := drovertest.Perform(t.Context(), m, "q", func(ctx context.Context, j *drover.Job[string]) error {
		_, err := m.Send(ctx, "q", "sent by the handler")
		return err
	}, "later", drover.After(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if p.Job.State != drover.StateCompleted {
		t.Fatalf("a job sent to run later: %+v, want it run at once", p.Job)
	}
	if ready := m.Jobs("q", drover.StateAvailable); len(ready) != 2 || ready[0].ID != other.ID || string(ready[1].Data) != `"sent by the handler"` {
		t.Errorf("ready jobs = %v, want the other and the one sent, left queued", ready)
	}
}

func TestPerformRefuses(t *testing.T) {
	ctx := t.Context()
	m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}})
	noop := func(context.Context, *drover.RawJob) error { return nil }
	if _, err := drovertest.Perform(ctx, m, "missing", noop, 1); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Errorf("unknown queue: err = %v, want ErrQueueNotFound", err)
	}
	first := send(t, m, "q", 1)
	if _, err := drovertest.Perform(ctx, m, "q", noop, 1, drover.DependsOn(first.ID)); !errors.Is(err, drover.ErrJobState) {
		t.Errorf("a job waiting for another: err = %v, want ErrJobState", err)
	}
	if _, err := drovertest.Perform(ctx, m, "q", noop, 1, drover.ID(first.ID)); !errors.Is(err, drover.ErrDuplicate) {
		t.Errorf("a duplicate: err = %v, want ErrDuplicate", err)
	}
}

func TestDrain(t *testing.T) {
	ctx := t.Context()
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	send(t, m, "q", "low")
	send(t, m, "q", "high", drover.Priority(1))
	send(t, m, "q", "fails")
	send(t, m, "q", "snoozes")
	send(t, m, "q", "later", drover.After(time.Hour))
	parent := send(t, m, "q", "parent")
	send(t, m, "q", "child", drover.DependsOn(parent.ID))
	var order []string
	d, err := drovertest.Drain(ctx, m, "q", func(ctx context.Context, j *drover.Job[string]) error {
		order = append(order, j.Data)
		switch j.Data {
		case "low":
			_, err := m.Send(ctx, "q", "spawned")
			return err
		case "fails":
			return errors.New("boom")
		case "snoozes":
			return drover.Snooze(time.Minute)
		}
		return nil
	}, drovertest.DrainConfig{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"high", "low", "fails", "snoozes", "parent", "child", "spawned"}
	if !slices.Equal(order, want) {
		t.Errorf("ran %q, want %q", order, want)
	}
	if d.Completed != 5 || d.Failed != 1 || d.Released != 1 || d.Cancelled != 0 || len(d.Attempts) != 7 {
		t.Errorf("drained = %+v", d)
	}
	if s := m.Jobs("q", drover.StateScheduled); len(s) != 2 {
		t.Errorf("scheduled jobs = %v, want the later and the snoozed ones left", s)
	}
}

func TestDrainScheduledRetries(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{MaxAttempts: 3})
	send(t, m, "q", "later", drover.After(time.Hour))
	flaky := send(t, m, "q", "flaky")
	send(t, m, "q", "doomed", drover.MaxAttempts(2))
	var order []string
	d, err := drovertest.Drain(t.Context(), m, "q", func(_ context.Context, j *drover.Job[string]) error {
		order = append(order, j.Data)
		switch {
		case j.Data == "flaky" && j.Attempt < 3:
			return drover.RetryAfter(time.Minute, errors.New("not yet"))
		case j.Data == "doomed":
			return errors.New("never")
		}
		return nil
	}, drovertest.DrainConfig{Scheduled: true})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"flaky", "doomed", "doomed", "flaky", "flaky", "later"}
	if !slices.Equal(order, want) {
		t.Errorf("ran %q, want %q", order, want)
	}
	if d.Completed != 2 || d.Failed != 4 {
		t.Errorf("drained = %+v", d)
	}
	if j := m.Job(flaky.ID); j.State != drover.StateCompleted || j.Failures != 2 || len(j.Errors) != 2 {
		t.Errorf("flaky job = %+v, want it completed on its third attempt", j)
	}
	if failed := m.Jobs("q", drover.StateFailed); len(failed) != 1 || failed[0].Failures != 2 {
		t.Errorf("failed jobs = %v, want the doomed one, after its own two attempts", failed)
	}
}

func TestDrainLimit(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	send(t, m, "q", 1)
	d, err := drovertest.Drain(t.Context(), m, "q", func(context.Context, *drover.RawJob) error {
		return drover.Snooze(0)
	}, drovertest.DrainConfig{Limit: 3})
	if err == nil || d.Released != 3 {
		t.Errorf("a job snoozing forever: drained %+v, %v; want the limit's error after 3", d, err)
	}
	if _, err := drovertest.Drain(t.Context(), drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q"}}), "missing",
		func(context.Context, *drover.RawJob) error { return nil }, drovertest.DrainConfig{}); !errors.Is(err, drover.ErrQueueNotFound) {
		t.Errorf("unknown queue: err = %v, want ErrQueueNotFound", err)
	}
}

func TestJobs(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	a := send(t, m, "a", 1)
	b := send(t, m, "b", 2, drover.After(time.Hour))
	c := send(t, m, "a", 3)
	claim(t, m, "a")
	ids := func(jobs []*drover.RawJob) []string {
		var out []string
		for _, j := range jobs {
			out = append(out, j.ID.String())
		}
		return out
	}
	if got := ids(m.Jobs("a")); !slices.Equal(got, []string{a.ID.String(), c.ID.String()}) {
		t.Errorf("queue a = %v", got)
	}
	if got := ids(m.Jobs("a", drover.StateAvailable)); !slices.Equal(got, []string{c.ID.String()}) {
		t.Errorf("queue a's ready jobs = %v", got)
	}
	if got := ids(m.Jobs("", drover.StateScheduled, drover.StateRunning)); !slices.Equal(got, []string{a.ID.String(), b.ID.String()}) {
		t.Errorf("scheduled or running jobs = %v", got)
	}
	m.Jobs("a")[0].Data[0] = 'x'
	if string(m.Job(a.ID).Data) != "1" {
		t.Error("changing a listed job changed the stored one")
	}
}
