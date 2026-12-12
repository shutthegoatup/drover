package drover

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func runOnce(t testing.TB, s *Supervisor) {
	t.Helper()
	if err := s.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPromote(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	s := NewSupervisor(c, SupervisorConfig{BatchSize: 2})
	var ids []string
	for i := range 5 {
		ids = append(ids, send(t, c, "q", i, After(time.Duration(i+1)*time.Minute)).ID.String())
	}
	clock.Advance(3 * time.Minute)
	runOnce(t, s)
	d, err := c.Depth(t.Context(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if d.Available != 3 {
		t.Fatalf("%d jobs ready after 3 minutes, want 3", d.Available)
	}
	for i, j := range fetch(t, c, "q", 5) {
		if j.ID.String() != ids[i] {
			t.Errorf("job %d is %s, want %s", i, j.ID, ids[i])
		}
	}
}

func TestOnPass(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	rows := map[Pass]int{}
	s := NewSupervisor(c, SupervisorConfig{OnPass: func(_ context.Context, p PassInfo) {
		if p.Err != nil {
			t.Errorf("%s pass: %v", p.Pass, p.Err)
		}
		rows[p.Pass] += p.Rows
	}})
	send(t, c, "q", 1, After(time.Minute))
	clock.Advance(time.Minute)
	runOnce(t, s)
	want := map[Pass]int{PassPromote: 1, PassExpire: 0, PassRelease: 0, PassCron: 0, PassRetain: 0}
	if !maps.Equal(rows, want) {
		t.Fatalf("passes reported %v, want %v", rows, want)
	}

	clear(rows)
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.RunOnce(stopped); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce on a done context: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("passes cut short by shutdown were reported: %v", rows)
	}
}

func TestRetention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "short", QueueConfig{Retention: time.Hour})
	declare(t, c, "forever", QueueConfig{Retention: -1})
	s := NewSupervisor(c, SupervisorConfig{BatchSize: 2})
	var short, forever []Sent
	for i := range 3 {
		short = append(short, send(t, c, "short", i))
		forever = append(forever, send(t, c, "forever", i))
	}
	for _, q := range []string{"short", "forever"} {
		for _, j := range fetch(t, c, q, 3) {
			if err := c.Complete(ctx, j.Lease(), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	pending := send(t, c, "short", "unfinished")

	clock.Advance(time.Hour - time.Second)
	runOnce(t, s)
	getJob(t, c, short[0].ID)

	clock.Advance(time.Second)
	runOnce(t, s)
	for _, sent := range short {
		if _, err := c.GetJob(ctx, sent.ID); !errors.Is(err, ErrJobNotFound) {
			t.Errorf("finished job %s outlived its retention: %v", sent.ID, err)
		}
	}
	getJob(t, c, pending.ID)
	for _, sent := range forever {
		getJob(t, c, sent.ID)
	}
}

func TestCronFiresOncePerOccurrence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	err := c.PutSchedule(ctx, Schedule{
		Name: "report", Queue: "q", Cron: "*/5 * * * *", Data: json.RawMessage(`{"kind":"report"}`), Priority: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	supervisors := []*Supervisor{NewSupervisor(c, SupervisorConfig{}), NewSupervisor(c, SupervisorConfig{})}
	runAll := func() {
		t.Helper()
		var wg sync.WaitGroup
		for _, s := range supervisors {
			wg.Go(func() {
				if err := s.RunOnce(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}

	runAll()
	scheds, err := c.Schedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := clock.Now().Add(5 * time.Minute); len(scheds) != 1 || !scheds[0].NextRunAt.Equal(want) {
		t.Fatalf("schedules = %+v, want next run at %s", scheds, want)
	}
	if d, _ := c.Depth(ctx, "q"); d.Available != 0 {
		t.Fatal("a new schedule fired before its first time")
	}

	clock.Advance(5 * time.Minute)
	runAll()
	runAll()
	jobs := fetch(t, c, "q", 10)
	if len(jobs) != 1 {
		t.Fatalf("%d jobs for one occurrence, want 1", len(jobs))
	}
	if string(jobs[0].Data) != `{"kind": "report"}` || jobs[0].Priority != 3 {
		t.Fatalf("scheduled job = %+v", jobs[0])
	}

	// An outage of several occurrences fires once.
	clock.Advance(time.Hour)
	runAll()
	if jobs := fetch(t, c, "q", 10); len(jobs) != 1 {
		t.Fatalf("%d jobs after an hour's outage, want 1", len(jobs))
	}
}

func TestPutScheduleKeepsNextRunUnlessTimingChanges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	s := NewSupervisor(c, SupervisorConfig{})
	put := func(cron string, data json.RawMessage) time.Time {
		t.Helper()
		if err := c.PutSchedule(ctx, Schedule{Name: "s", Queue: "q", Cron: cron, Data: data}); err != nil {
			t.Fatal(err)
		}
		runOnce(t, s)
		scheds, err := c.Schedules(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return scheds[0].NextRunAt
	}
	hourly := put("0 * * * *", json.RawMessage(`1`))
	if again := put("0 * * * *", json.RawMessage(`2`)); !again.Equal(hourly) {
		t.Errorf("changing only the payload moved the next run from %s to %s", hourly, again)
	}
	if daily := put("0 0 * * *", json.RawMessage(`2`)); daily.Equal(hourly) {
		t.Error("changing the expression kept the old next run")
	}
	if err := c.DeleteSchedule(ctx, "s"); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteSchedule(ctx, "s"); !errors.Is(err, ErrScheduleNotFound) {
		t.Fatalf("deleting twice: err = %v, want ErrScheduleNotFound", err)
	}
}

func TestScheduleRunOnStart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	supervisors := []*Supervisor{NewSupervisor(c, SupervisorConfig{}), NewSupervisor(c, SupervisorConfig{})}
	put := func(cron string) {
		t.Helper()
		if err := c.PutSchedule(ctx, Schedule{Name: "s", Queue: "q", Cron: cron, RunOnStart: true}); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for _, s := range supervisors {
			wg.Go(func() {
				if err := s.RunOnce(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}

	put("0 * * * *")
	if n := ready(t, c, "q"); n != 1 {
		t.Fatalf("a new schedule that runs on start sent %d jobs, want 1", n)
	}
	put("0 * * * *")
	if n := ready(t, c, "q"); n != 1 {
		t.Fatalf("putting it again unchanged sent %d more jobs", n-1)
	}
	put("30 * * * *")
	if n := ready(t, c, "q"); n != 2 {
		t.Fatalf("changing its expression sent %d more jobs, want 1", n-1)
	}
	clock.Advance(time.Hour)
	put("30 * * * *")
	if n := ready(t, c, "q"); n != 3 {
		t.Fatalf("its next time sent %d more jobs, want 1", n-2)
	}
}

func ready(t *testing.T, c *Client, queue string) int {
	t.Helper()
	d, err := c.Depth(t.Context(), queue)
	if err != nil {
		t.Fatal(err)
	}
	return d.Available
}

func TestScheduleMaxAttempts(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	s := NewSupervisor(c, SupervisorConfig{})
	if err := c.PutSchedule(t.Context(), Schedule{Name: "s", Queue: "q", Cron: "* * * * *", MaxAttempts: 2, Tags: []string{"cron", "s"}}); err != nil {
		t.Fatal(err)
	}
	runOnce(t, s)
	clock.Advance(time.Minute)
	runOnce(t, s)
	if j := fetchOne(t, c, "q"); j.MaxAttempts != 2 || j.Key != "" || !slices.Equal(j.Tags, []string{"cron", "s"}) {
		t.Fatalf("scheduled job: MaxAttempts %d, key %q, tags %q; want 2, none and the schedule's", j.MaxAttempts, j.Key, j.Tags)
	}
}

func TestScheduleUniqueWhileUnfinished(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{Lease: time.Hour})
	var fired []int
	s := NewSupervisor(c, SupervisorConfig{OnPass: func(_ context.Context, p PassInfo) {
		if p.Pass == PassCron {
			fired = append(fired, p.Rows)
		}
	}})
	if err := c.PutSchedule(ctx, Schedule{Name: "s", Queue: "q", Cron: "* * * * *", UniqueWhileUnfinished: true}); err != nil {
		t.Fatal(err)
	}
	runOnce(t, s)
	tick := func() {
		t.Helper()
		clock.Advance(time.Minute)
		fired = fired[:0]
		runOnce(t, s)
	}

	tick()
	j := fetchOne(t, c, "q")
	if j.MaxAttempts != 0 {
		t.Errorf("scheduled job's MaxAttempts = %d, want the queue's", j.MaxAttempts)
	}
	tick()
	if n := ready(t, c, "q"); n != 0 || !slices.Equal(fired, []int{0}) {
		t.Fatalf("fired while its last job ran: %d jobs ready, cron pass counted %v", n, fired)
	}
	if err := c.Complete(ctx, j.Lease(), nil); err != nil {
		t.Fatal(err)
	}
	tick()
	if n := ready(t, c, "q"); n != 1 || !slices.Equal(fired, []int{1}) {
		t.Fatalf("once its last job finished: %d jobs ready, cron pass counted %v; want 1", n, fired)
	}
}

// Changing any one option of a schedule is stored.
func TestPutScheduleStoresEachOption(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	base := Schedule{Name: "s", Queue: "q", Cron: "* * * * *"}
	for _, change := range []func(*Schedule){
		func(s *Schedule) { s.RunOnStart = true },
		func(s *Schedule) { s.MaxAttempts = 3 },
		func(s *Schedule) { s.UniqueWhileUnfinished = true },
		func(s *Schedule) { s.Tags = []string{"t"} },
	} {
		want := base
		change(&want)
		for _, s := range []Schedule{base, want} {
			if err := c.PutSchedule(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		scheds, err := c.Schedules(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got := scheds[0]
		if got.RunOnStart != want.RunOnStart || got.MaxAttempts != want.MaxAttempts ||
			got.UniqueWhileUnfinished != want.UniqueWhileUnfinished || !slices.Equal(got.Tags, want.Tags) {
			t.Errorf("put %+v, stored %+v", want, got)
		}
	}
}

func TestPutScheduleRejects(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	data := json.RawMessage(`{}`)
	tests := []struct {
		name string
		s    Schedule
	}{
		{"no name", Schedule{Queue: "q", Cron: "* * * * *", Data: data}},
		{"bad cron", Schedule{Name: "s", Queue: "q", Cron: "not cron", Data: data}},
		{"unknown zone", Schedule{Name: "s", Queue: "q", Cron: "* * * * *", TimeZone: "Mars/Olympus", Data: data}},
		{"never runs", Schedule{Name: "s", Queue: "q", Cron: "0 0 30 2 *", Data: data}},
		{"bad data", Schedule{Name: "s", Queue: "q", Cron: "* * * * *", Data: json.RawMessage(`{`)}},
		{"negative max attempts", Schedule{Name: "s", Queue: "q", Cron: "* * * * *", MaxAttempts: -1}},
		{"priority out of range", Schedule{Name: "s", Queue: "q", Cron: "* * * * *", Priority: math.MaxInt32 + 1}},
		{"empty tag", Schedule{Name: "s", Queue: "q", Cron: "* * * * *", Tags: []string{""}}},
		{"tag given twice", Schedule{Name: "s", Queue: "q", Cron: "* * * * *", Tags: []string{"a", "a"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := c.PutSchedule(t.Context(), tt.s); err == nil {
				t.Errorf("%+v was accepted", tt.s)
			}
		})
	}
	if err := c.PutSchedule(t.Context(), Schedule{Name: "s", Queue: "q", Cron: "* * * * *"}); err != nil {
		t.Errorf("a schedule with no data: %v", err)
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	if h, err := c.Health(ctx); err != nil || len(h) != 0 {
		t.Fatalf("health before any pass = %+v, %v", h, err)
	}
	runOnce(t, NewSupervisor(c, SupervisorConfig{}))
	clock.Advance(time.Minute)
	h, err := c.Health(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[Pass]time.Duration{}
	for _, p := range h {
		got[p.Pass] = p.Age
	}
	for _, pass := range []Pass{PassPromote, PassExpire, PassCron, PassRetain} {
		if got[pass] != time.Minute {
			t.Errorf("%s: age %v, want 1m", pass, got[pass])
		}
	}
}

// Recording a round's passes is bounded by Interval only at shutdown: a database slower than
// that, as under load, must not fail a round whose passes all succeeded.
func TestHealthRecordsPassesSlowerThanInterval(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	if err := NewSupervisor(c, SupervisorConfig{Interval: time.Nanosecond}).RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	h, err := c.Health(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(h) == 0 {
		t.Fatal("no pass recorded")
	}
}

// stopsAfterPromote cancels the round's context once a promote batch has run, as a shutdown
// arriving between two batches would.
type stopsAfterPromote struct {
	DB
	stop context.CancelFunc
}

func (s stopsAfterPromote) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := s.DB.Exec(ctx, sql, args...)
	if strings.Contains(sql, "-- name: PromoteJobs ") {
		s.stop()
	}
	return tag, err
}

// A pass that shutdown cut short between batches is neither reported nor recorded.
func TestPassCutShortBetweenBatchesIsNotReported(t *testing.T) {
	t.Parallel()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	for i := range 3 {
		send(t, c, "q", i, After(time.Minute))
	}
	clock.Advance(2 * time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c.db = stopsAfterPromote{c.db, cancel}
	var reported []Pass
	s := NewSupervisor(c, SupervisorConfig{BatchSize: 2, OnPass: func(_ context.Context, p PassInfo) {
		reported = append(reported, p.Pass)
	}})
	if err := s.RunOnce(ctx); err == nil {
		t.Error("a round cut short reported no error")
	}
	if slices.Contains(reported, PassPromote) {
		t.Error("OnPass reported the promote pass shutdown cut short")
	}
	h, err := c.Health(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range h {
		if p.Pass == PassPromote {
			t.Error("Health records the promote pass shutdown cut short")
		}
	}
}

// A round cut short by shutdown still records the passes that finished before it.
func TestHealthRecordsPassesFinishedBeforeShutdown(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := NewSupervisor(c, SupervisorConfig{OnPass: func(_ context.Context, p PassInfo) {
		if p.Pass == PassExpire {
			cancel()
		}
	}})
	if err := s.RunOnce(ctx); err == nil {
		t.Fatal("a round cancelled before its cron pass did not report it")
	}
	h, err := c.Health(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var got []Pass
	for _, p := range h {
		got = append(got, p.Pass)
	}
	if want := []Pass{PassExpire, PassPromote}; !slices.Equal(got, want) {
		t.Fatalf("recorded %v, want %v", got, want)
	}
}

func TestSupervisorRunStopsWithContext(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- NewSupervisor(c, SupervisorConfig{Interval: time.Millisecond}).Run(ctx) }()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

func TestScheduleToMissingQueueSkips(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	if err := c.PutSchedule(ctx, Schedule{Name: "s", Queue: "missing", Cron: "* * * * *", Data: json.RawMessage(`1`)}); err != nil {
		t.Fatal(err)
	}
	s := NewSupervisor(c, SupervisorConfig{})
	runOnce(t, s)
	clock.Advance(time.Minute)
	runOnce(t, s)
	scheds, err := c.Schedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := clock.Now().Add(time.Minute); !scheds[0].NextRunAt.Equal(want) {
		t.Fatalf("next run = %s, want %s", scheds[0].NextRunAt, want)
	}
}

// A schedule whose zone this host lacks waits ScheduleRetry, and does not hold up others.
func TestBrokenScheduleBacksOff(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	declare(t, c, "q", QueueConfig{})
	if err := c.PutSchedule(ctx, Schedule{Name: "good", Queue: "q", Cron: "* * * * *"}); err != nil {
		t.Fatal(err)
	}
	_, err := pool(t).Exec(ctx, `INSERT INTO `+c.Schema()+`.schedule
		(name, queue, cron, time_zone, priority, data, created_at, updated_at)
		VALUES ('broken', 'q', '* * * * *', 'Mars/Olympus', 0, '{}', now(), now())`)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSupervisor(c, SupervisorConfig{BatchSize: 1, ScheduleRetry: 30 * time.Minute})
	runOnce(t, s)
	runOnce(t, s)
	next := map[string]time.Time{}
	scheds, err := c.Schedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range scheds {
		next[sc.Name] = sc.NextRunAt
	}
	if want := clock.Now().Add(30 * time.Minute); !next["broken"].Equal(want) {
		t.Errorf("broken schedule's next run = %s, want %s", next["broken"], want)
	}
	if want := clock.Now().Add(time.Minute); !next["good"].Equal(want) {
		t.Errorf("good schedule's next run = %s, want %s", next["good"], want)
	}
}
