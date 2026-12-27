package droverpg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/cron"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/pgdb"
)

// SupervisorConfig configures a Supervisor. The zero value is ready to use.
type SupervisorConfig struct {
	// Interval is how often deferred jobs are made ready, run-out leases are failed and
	// schedules fire. Default 1s.
	Interval time.Duration

	// RetainInterval is how often finished jobs past their queue's Retention are deleted.
	// Default 1m.
	RetainInterval time.Duration

	// BatchSize is the most rows one statement touches. Default 1,000.
	BatchSize int

	// ScheduleRetry is how long a schedule whose next run cannot be worked out waits before
	// the supervisor tries again, as when its time zone is missing from this host. Default 1h.
	// The schedule then runs once, late, on the first host that can work it out, as after
	// downtime; so a host missing the zone delays a run rather than dropping it.
	ScheduleRetry time.Duration

	// OnPass, if set, is called after each pass, for metrics, with Run's context's values. A
	// pass that shutdown cut short is not reported.
	OnPass func(context.Context, PassInfo)

	// Logger receives the supervisor's logs. Default: the client's.
	Logger *slog.Logger
}

// Supervisor keeps time for a schema: it makes deferred and retrying jobs ready, fails
// attempts whose lease ran out, fires schedules and deletes old finished jobs. Without one
// running, deferred jobs wait and abandoned jobs stay leased. Several may run at once; each
// pass takes its rows with SKIP LOCKED, so they share the work rather than repeat it.
type Supervisor struct {
	c   *Client
	cfg SupervisorConfig

	// sweep is where the release pass reads the dependency table next.
	sweep struct {
		sync.Mutex
		after, until uuid.UUID
	}
}

// NewSupervisor returns a Supervisor for c's schema.
func NewSupervisor(c *Client, cfg SupervisorConfig) *Supervisor {
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.RetainInterval <= 0 {
		cfg.RetainInterval = time.Minute
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1000
	}
	if cfg.ScheduleRetry <= 0 {
		cfg.ScheduleRetry = time.Hour
	}
	if cfg.Logger == nil {
		cfg.Logger = c.logger
	}
	return &Supervisor{c: c, cfg: cfg}
}

var _ drover.Supervised = (*Client)(nil)

// Supervise runs a Supervisor with Config.Supervisor until ctx is done, as a drover.Worker
// on the client has it do.
func (c *Client) Supervise(ctx context.Context) error {
	return NewSupervisor(c, c.supervisor).Run(ctx)
}

// Pass names a supervisor pass, as Health reports it.
type Pass string

const (
	PassPromote Pass = "promote"
	PassExpire  Pass = "expire"
	PassCron    Pass = "cron"
	PassRetain  Pass = "retain"
	// PassRelease releases jobs left waiting for jobs that have already finished. Each pass
	// reads the next BatchSize rows of what jobs wait for, so a job may take several passes
	// to be reached.
	PassRelease Pass = "release"
)

// PassInfo describes one supervisor pass.
type PassInfo struct {
	Pass Pass
	// Rows is how many rows the pass changed.
	Rows int
	Took time.Duration
	Err  error
}

// Run supervises until ctx is done, then returns nil. A failed pass is logged and tried
// again at the next tick.
func (s *Supervisor) Run(ctx context.Context) error {
	tick := time.NewTicker(s.cfg.Interval)
	defer tick.Stop()
	var lastRetain time.Time
	for {
		retain := time.Since(lastRetain) >= s.cfg.RetainInterval
		ran, err := s.pass(ctx, retain)
		if err != nil && ctx.Err() == nil {
			s.cfg.Logger.ErrorContext(ctx, "drover: supervisor pass failed", "error", err)
		}
		if slices.Contains(ran, PassRetain) {
			lastRetain = time.Now()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// RunOnce runs every pass once, retention included.
func (s *Supervisor) RunOnce(ctx context.Context) error {
	_, err := s.pass(ctx, true)
	return err
}

type pass struct {
	name Pass
	// run does the pass and returns how many rows it changed.
	run func(context.Context) (int, error)
}

// pass runs the passes and returns those that succeeded.
func (s *Supervisor) pass(ctx context.Context, retain bool) ([]Pass, error) {
	passes := []pass{{PassPromote, s.promote}, {PassExpire, s.expire}, {PassRelease, s.release}, {PassCron, s.cron}}
	if retain {
		passes = append(passes, pass{PassRetain, s.retain})
	}
	var ran []Pass
	var errs []error
	for _, p := range passes {
		started := time.Now()
		n, err := p.run(ctx)
		if err != nil && ctx.Err() != nil {
			errs = append(errs, fmt.Errorf("drover: %s pass: %w", p.name, err))
			break
		}
		if s.cfg.OnPass != nil {
			s.cfg.OnPass(context.WithoutCancel(ctx), PassInfo{Pass: p.name, Rows: n, Took: time.Since(started), Err: err})
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("drover: %s pass: %w", p.name, err))
			continue
		}
		if n > 0 {
			s.cfg.Logger.DebugContext(ctx, "drover: supervisor pass", "pass", p.name, "rows", n)
		}
		ran = append(ran, p.name)
	}
	if len(ran) > 0 {
		names := make([]string, len(ran))
		for i, p := range ran {
			names[i] = string(p)
		}
		markCtx := ctx
		if ctx.Err() != nil {
			// Passes that finished before shutdown cut the round short are recorded all the
			// same, within an interval so that a stalled database cannot hold shutdown up.
			var cancel context.CancelFunc
			markCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), s.cfg.Interval)
			defer cancel()
		}
		if err := s.c.queries.MarkPasses(markCtx, s.c.conn(), dbsqlc.MarkPassesParams{Pass: names, Now: s.c.clock()}); err != nil {
			errs = append(errs, err)
		}
	}
	return ran, errors.Join(errs...)
}

// drain repeats a step while it fills its batch. A context done between batches cuts the
// pass short, and is its error.
func (s *Supervisor) drain(ctx context.Context, step func() (int, error)) (int, error) {
	total := 0
	for {
		n, err := step()
		total += n
		if err != nil || n < s.cfg.BatchSize {
			return total, err
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
	}
}

func (s *Supervisor) promote(ctx context.Context) (int, error) {
	return s.drain(ctx, func() (int, error) {
		n, err := s.c.queries.PromoteJobs(ctx, s.c.conn(), dbsqlc.PromoteJobsParams{
			Now: s.c.clock(), Max: int32(s.cfg.BatchSize),
		})
		return int(n), err
	})
}

var (
	leaseExpiredJSON = drover.ErrorJSON(errors.New("lease expired"))
	timeLimitJSON    = drover.ErrorJSON(errors.New("time limit exceeded"))
)

// release reads the next slice of the dependency table and releases the jobs waiting on
// those of it that finished without releasing them. A pass reads one slice, so its cost
// does not grow with the number of jobs waiting. A sweep ends at the greatest key the table
// held when it began, so jobs sent waiting meanwhile cannot keep it from starting again.
func (s *Supervisor) release(ctx context.Context) (int, error) {
	s.sweep.Lock()
	defer s.sweep.Unlock()
	if s.sweep.after == (uuid.UUID{}) {
		end, err := s.c.queries.DependencySweepEnd(ctx, s.c.conn())
		if err != nil {
			return 0, err
		}
		s.sweep.until = end
	}
	slice, err := s.c.queries.DependencySlice(ctx, s.c.conn(), dbsqlc.DependencySliceParams{
		After: s.sweep.after, Until: s.sweep.until, Max: int32(s.cfg.BatchSize),
	})
	if err != nil {
		return 0, err
	}
	var finished []uuid.UUID
	edges := 0
	for _, w := range slice {
		edges += int(w.Edges)
		if w.Finished {
			finished = append(finished, w.DependsOnID)
		}
	}
	changed := 0
	if len(finished) > 0 {
		err := s.c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			var err error
			changed, err = s.c.releaseCounting(ctx, tx, finished)
			return err
		})
		if err != nil {
			return 0, err
		}
	}
	if edges < s.cfg.BatchSize {
		s.sweep.after = uuid.UUID{}
	} else {
		s.sweep.after = slice[len(slice)-1].DependsOnID
	}
	return changed, nil
}

// expire fails the attempts whose lease ran out. The rows stay locked from selection to
// failure, so other supervisors skip them.
func (s *Supervisor) expire(ctx context.Context) (int, error) {
	return s.drain(ctx, func() (int, error) {
		failed := 0
		err := s.c.conn().InTx(ctx, func(tx pgdb.Conn) error {
			expired, err := s.c.queries.ExpiredLeases(ctx, tx, dbsqlc.ExpiredLeasesParams{
				Now: s.c.clock(), Max: int32(s.cfg.BatchSize),
			})
			if err != nil || len(expired) == 0 {
				return err
			}
			arg := dbsqlc.FailJobsParams{Now: s.c.clock(), ExpiredOnly: true}
			for _, e := range expired {
				reason := leaseExpiredJSON
				if e.TimedOut {
					reason = timeLimitJSON
				}
				arg.ID = append(arg.ID, e.ID)
				arg.Queue = append(arg.Queue, e.Queue)
				arg.Attempt = append(arg.Attempt, e.Attempt)
				arg.Error = append(arg.Error, reason)
				arg.RetryAfter = append(arg.RetryAfter, 0)
				arg.HasRetryAfter = append(arg.HasRetryAfter, false)
				arg.DeadLetterID = append(arg.DeadLetterID, uuid.NewV7())
			}
			rows, err := s.c.queries.FailJobs(ctx, tx, arg)
			failed = len(rows)
			if err != nil {
				return err
			}
			var ended []uuid.UUID
			for _, r := range rows {
				if r.State == dbsqlc.JobStateFailed {
					ended = append(ended, r.ID)
				}
			}
			return s.c.releaseDependents(ctx, tx, ended)
		})
		return failed, err
	})
}

func (s *Supervisor) retain(ctx context.Context) (int, error) {
	return s.drain(ctx, func() (int, error) {
		n, err := s.c.queries.DeleteFinished(ctx, s.c.conn(), dbsqlc.DeleteFinishedParams{
			Now: s.c.clock(), Max: int32(s.cfg.BatchSize),
		})
		return int(n), err
	})
}

// cron fires due schedules. A schedule that missed several times while no supervisor ran
// fires once, then waits for its next time after now.
func (s *Supervisor) cron(ctx context.Context) (int, error) {
	due, err := s.c.queries.AnyScheduleDue(ctx, s.c.conn(), s.c.clock())
	if err != nil || !due {
		return 0, err
	}
	fired := 0
	err = pgx.BeginFunc(ctx, s.c.db, func(tx pgx.Tx) error {
		c := s.c.With(tx)
		rows, err := c.queries.LockDueSchedules(ctx, c.conn(), dbsqlc.LockDueSchedulesParams{
			Now: c.clock(), Max: int32(s.cfg.BatchSize),
		})
		if err != nil {
			return err
		}
		var next dbsqlc.SetScheduleNextRunsParams
		for _, r := range rows {
			at, err := nextRun(r.Cron, r.TimeZone, r.Now)
			if err != nil {
				s.cfg.Logger.ErrorContext(ctx, "drover: schedule has no next run; trying again later",
					"schedule", r.Name, "error", err, "retry", s.cfg.ScheduleRetry)
				at = r.Now.Add(s.cfg.ScheduleRetry)
			} else if r.NextRunAt != nil || r.RunOnStart {
				sent, err := s.fire(ctx, c, r)
				if err != nil {
					return err
				}
				if sent {
					fired++
				}
			}
			next.Name = append(next.Name, r.Name)
			next.NextRunAt = append(next.NextRunAt, at)
		}
		return c.queries.SetScheduleNextRuns(ctx, c.conn(), next)
	})
	return fired, err
}

// fire sends the schedule's job and reports whether it sent one.
func (s *Supervisor) fire(ctx context.Context, c *Client, r dbsqlc.LockDueSchedulesRow) (bool, error) {
	opts := []drover.SendOption{drover.Priority(int(r.Priority)), drover.MaxAttempts(int(deref(r.MaxAttempts)))}
	if r.UniqueWhileUnfinished {
		opts = append(opts, drover.UniqueWhileUnfinished(scheduleKey(r.Name)))
	}
	if r.GroupKey != "" {
		opts = append(opts, drover.Group(r.GroupKey))
	}
	sent, err := c.Send(ctx, r.Queue, json.RawMessage(r.Data), opts...)
	switch {
	case errors.Is(err, drover.ErrQueueNotFound):
		s.cfg.Logger.WarnContext(ctx, "drover: schedule's queue does not exist", "schedule", r.Name, "queue", r.Queue)
		return false, nil
	case err != nil:
		return false, err
	case sent.Duplicate:
		s.cfg.Logger.DebugContext(ctx, "drover: schedule's last job has not finished; skipping", "schedule", r.Name)
		return false, nil
	}
	return true, nil
}

func nextRun(expression, zone string, after time.Time) (time.Time, error) {
	expr, err := cron.Parse(expression)
	if err != nil {
		return time.Time{}, err
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return time.Time{}, err
	}
	return expr.Next(after, loc)
}

// PassHealth is when a supervisor pass last ran in the schema.
type PassHealth struct {
	Pass  Pass
	RanAt time.Time
	// Age is how long ago, by the database's clock.
	Age time.Duration
}

// Health reports when each supervisor pass last ran, by any supervisor. A pass that has
// not run for several intervals means no supervisor is working.
func (c *Client) Health(ctx context.Context) ([]PassHealth, error) {
	rows, err := c.queries.Passes(ctx, c.conn(), c.clock())
	if err != nil {
		return nil, err
	}
	out := make([]PassHealth, len(rows))
	for i, r := range rows {
		out[i] = PassHealth{Pass: Pass(r.Pass), RanAt: r.RanAt, Age: r.Age}
	}
	return out, nil
}
