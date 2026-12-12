package drover

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

// Schedule sends a job to a queue at the times a cron expression names. The zero value of
// each option leaves the job as a plain Send would.
type Schedule struct {
	Name  string
	Queue string
	// Cron has five fields, or six with seconds first, or is a macro such as @hourly.
	Cron string
	// TimeZone is an IANA zone the expression is read in. Default UTC.
	TimeZone string
	Data     json.RawMessage
	Priority int

	// RunOnStart fires the schedule as soon as a supervisor sees it start: when it is
	// created, and when its expression or zone changes. Otherwise it first fires at its
	// next time. Putting it again unchanged does not fire it. A supervisor older than this
	// option that sees the start first skips the firing for good.
	RunOnStart bool

	// MaxAttempts overrides the queue's MaxAttempts for the jobs it sends.
	MaxAttempts int

	// UniqueWhileUnfinished skips a firing while the job the schedule last sent to its
	// queue has not finished, so that a frequent schedule does not pile up jobs behind a
	// slow worker. Its jobs hold the dedupe key "drover:schedule:" and the schedule's name;
	// keys with that prefix are drover's.
	UniqueWhileUnfinished bool

	// Tags are given to each job the schedule sends, as the Tags option gives them.
	Tags []string

	// Group, if set, puts each job the schedule sends in that group, as the Group option
	// does. A supervisor older than Group sends them without one.
	Group string

	// NextRunAt is when the schedule next fires; zero until the supervisor has worked it out.
	NextRunAt time.Time
}

// scheduleKey is the dedupe key of the jobs a schedule with UniqueWhileUnfinished sends.
func scheduleKey(name string) string { return "drover:schedule:" + name }

// PutSchedule creates the schedule, or replaces the one with its name. The supervisor
// sends its jobs. A schedule keeps its next run unless its expression or zone changes.
func (c *Client) PutSchedule(ctx context.Context, s Schedule) error {
	if s.Name == "" || s.Queue == "" {
		return invalidf("drover: a schedule needs a name and a queue")
	}
	if s.MaxAttempts < 0 || s.MaxAttempts > math.MaxInt32 {
		return invalidf("drover: schedule %q: MaxAttempts %d out of range", s.Name, s.MaxAttempts)
	}
	if err := checkTags(s.Tags); err != nil {
		return invalidf("drover: schedule %q: %w", s.Name, err)
	}
	if s.Group != "" {
		if err := checkGroup(s.Group); err != nil {
			return invalidf("drover: schedule %q: %w", s.Name, err)
		}
	}
	if s.TimeZone == "" {
		s.TimeZone = "UTC"
	}
	if s.Priority < math.MinInt32 || s.Priority > math.MaxInt32 {
		return invalidf("drover: schedule %q: priority %d out of range", s.Name, s.Priority)
	}
	expr, err := parseCron(s.Cron)
	if err != nil {
		return err
	}
	loc, err := time.LoadLocation(s.TimeZone)
	if err != nil {
		return invalidf("drover: schedule %q: %w", s.Name, err)
	}
	ref := time.Now()
	if now := c.clock(); now != nil {
		ref = *now
	}
	if _, err := expr.next(ref, loc); err != nil {
		return invalidf("drover: schedule %q: cron %q never fires: %w", s.Name, s.Cron, err)
	}
	data, err := encode(s.Data)
	if err != nil {
		return invalidf("drover: schedule %q: encoding data: %w", s.Name, err)
	}
	var maxAttempts *int32
	if s.MaxAttempts > 0 {
		n := int32(s.MaxAttempts)
		maxAttempts = &n
	}
	return c.queries.PutSchedule(ctx, c.conn(), dbsqlc.PutScheduleParams{
		Name: s.Name, Queue: s.Queue, Cron: s.Cron, TimeZone: s.TimeZone,
		Priority: int32(s.Priority), Data: data, RunOnStart: s.RunOnStart, MaxAttempts: maxAttempts,
		UniqueWhileUnfinished: s.UniqueWhileUnfinished, Tags: nilIfEmpty(s.Tags), GroupKey: s.Group,
		Now: c.clock(),
	})
}

// DeleteSchedule deletes the schedule.
func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	n, err := c.queries.DeleteSchedule(ctx, c.conn(), name)
	if err == nil && n == 0 {
		err = fmt.Errorf("%w: %q", ErrScheduleNotFound, name)
	}
	return err
}

// Schedules returns every schedule, by name.
func (c *Client) Schedules(ctx context.Context) ([]Schedule, error) {
	rows, err := c.queries.ListSchedules(ctx, c.conn())
	if err != nil {
		return nil, err
	}
	out := make([]Schedule, len(rows))
	for i, r := range rows {
		out[i] = Schedule{
			Name: r.Name, Queue: r.Queue, Cron: r.Cron, TimeZone: r.TimeZone,
			Data: json.RawMessage(r.Data), Priority: int(r.Priority), RunOnStart: r.RunOnStart,
			MaxAttempts: int(deref(r.MaxAttempts)), UniqueWhileUnfinished: r.UniqueWhileUnfinished,
			Tags: r.Tags, Group: r.GroupKey, NextRunAt: deref(r.NextRunAt),
		}
	}
	return out, nil
}

// nilIfEmpty stores no tags as NULL, as a job's are, so that a schedule given an empty slice
// is unchanged from one given none.
func nilIfEmpty(tags []string) []string {
	if len(tags) == 0 {
		return nil
	}
	return tags
}
