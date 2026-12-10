package drover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

// Schedule sends a job to a queue at the times a cron expression names.
type Schedule struct {
	Name  string
	Queue string
	// Cron has five fields, or six with seconds first, or is a macro such as @hourly.
	Cron string
	// TimeZone is an IANA zone the expression is read in. Default UTC.
	TimeZone string
	Data     json.RawMessage
	Priority int
	// NextRunAt is when the schedule next fires; zero until the supervisor has worked it out.
	NextRunAt time.Time
}

// PutSchedule creates the schedule, or replaces the one with its name. The supervisor
// sends its jobs. A schedule keeps its next run unless its expression or zone changes.
func (c *Client) PutSchedule(ctx context.Context, s Schedule) error {
	if s.Name == "" || s.Queue == "" {
		return errors.New("drover: a schedule needs a name and a queue")
	}
	if s.TimeZone == "" {
		s.TimeZone = "UTC"
	}
	expr, err := parseCron(s.Cron)
	if err != nil {
		return err
	}
	loc, err := time.LoadLocation(s.TimeZone)
	if err != nil {
		return fmt.Errorf("drover: schedule %q: %w", s.Name, err)
	}
	if _, err := expr.next(time.Now(), loc); err != nil {
		return fmt.Errorf("drover: schedule %q: %w", s.Name, err)
	}
	data, err := encode(s.Data)
	if err != nil {
		return fmt.Errorf("drover: schedule %q: encoding data: %w", s.Name, err)
	}
	return c.queries.PutSchedule(ctx, c.conn(), dbsqlc.PutScheduleParams{
		Name: s.Name, Queue: s.Queue, Cron: s.Cron, TimeZone: s.TimeZone,
		Priority: int32(s.Priority), Data: data, Now: c.clock(),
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
			Data: json.RawMessage(r.Data), Priority: int(r.Priority), NextRunAt: deref(r.NextRunAt),
		}
	}
	return out, nil
}
