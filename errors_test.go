package drover

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"uuid"
)

func TestBadArgumentsAreErrInvalid(t *testing.T) {
	c, _ := newClient(t, Config{})
	ctx := t.Context()
	p := pool(t)
	bad := json.RawMessage("{")
	daily := Schedule{Name: "s", Queue: "q", Cron: "0 0 * * *"}
	with := func(f func(*Schedule)) Schedule { s := daily; f(&s); return s }

	for name, err := range map[string]error{
		"New schema":               second(New(p, Config{Schema: "Not_Lower"})),
		"New DepthCap":             second(New(p, Config{DepthCap: -1})),
		"New QueueDefaults":        second(New(p, Config{QueueDefaults: QueueConfig{MaxAttempts: -1}})),
		"MigrationFiles format":    second(MigrationFiles("drover", "nope")),
		"MigrateTo version":        c.MigrateTo(ctx, -1),
		"DeclareQueue name":        c.DeclareQueue(ctx, "..", QueueConfig{}),
		"DeclareQueue dead letter": c.DeclareQueue(ctx, "q", QueueConfig{DeadLetter: "q"}),
		"DeclareQueue config":      c.DeclareQueue(ctx, "q", QueueConfig{Lease: -1}),
		"PutSchedule name":         c.PutSchedule(ctx, with(func(s *Schedule) { s.Name = "" })),
		"PutSchedule MaxAttempts":  c.PutSchedule(ctx, with(func(s *Schedule) { s.MaxAttempts = -1 })),
		"PutSchedule cron":         c.PutSchedule(ctx, with(func(s *Schedule) { s.Cron = "* *" })),
		"PutSchedule cron field":   c.PutSchedule(ctx, with(func(s *Schedule) { s.Cron = "0 99 * * *" })),
		"PutSchedule never fires":  c.PutSchedule(ctx, with(func(s *Schedule) { s.Cron = "0 0 30 2 *" })),
		"PutSchedule zone":         c.PutSchedule(ctx, with(func(s *Schedule) { s.TimeZone = "Nowhere/Nope" })),
		"PutSchedule data":         c.PutSchedule(ctx, with(func(s *Schedule) { s.Data = bad })),
		"PutSchedule tags":         c.PutSchedule(ctx, with(func(s *Schedule) { s.Tags = []string{""} })),
		"PutSchedule group":        c.PutSchedule(ctx, with(func(s *Schedule) { s.Group = "\x00" })),
		"Send group":               second(c.Send(ctx, "q", 1, Group(""))),
		"Fetch limit":              second(c.Fetch(ctx, "q", 0)),
		"ListJobs limit":           second(c.ListJobs(ctx, "q", StateAvailable, ListOptions{Limit: -1})),
		"ListJobs cursor":          second(c.ListJobs(ctx, "q", StateAvailable, ListOptions{After: "!"})),
		"ListJobs state":           second(c.ListJobs(ctx, "q", "nope", ListOptions{})),
		"Complete output":          c.Complete(ctx, Lease{}, bad),
		"CompleteJob output":       second(c.CompleteJob(ctx, uuid.UUID{}, bad)),
		"Fail error":               c.Fail(ctx, Lease{}, Failure{Error: bad}),
		"Cancel reason":            c.Cancel(ctx, Lease{}, bad),
		"Extend progress":          second(c.Extend(ctx, Heartbeat{Progress: bad})),
	} {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
		if err != nil && strings.Count(err.Error(), "drover:") > 1 {
			t.Errorf("%s: %q repeats the drover: prefix", name, err)
		}
	}
}

func second[T any](_ T, err error) error { return err }
