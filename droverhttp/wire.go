// Package droverhttp serves drover's lease protocol over HTTP, and is a client of it, so
// that workers can lease jobs without a database connection.
//
// The protocol is specified by [Spec], an OpenAPI 3.1 document. Durations on the wire are
// whole milliseconds, which a client counts from when it sent the request, so its clock
// never has to agree with the server's.
package droverhttp

import (
	_ "embed"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp/internal/wire"
)

// Spec is the protocol's OpenAPI 3.1 document.
//
//go:embed openapi.json
var Spec []byte

func millis(d time.Duration) int64 { return d.Milliseconds() }

func duration(ms int64) time.Duration { return time.Duration(ms) * time.Millisecond }

func toWire(j *drover.RawJob) wire.Job {
	w := wire.Job{
		ID: j.ID, Queue: j.Queue, Attempt: j.Attempt, Failures: j.Failures,
		MaxAttempts: j.MaxAttempts, Priority: j.Priority, Key: j.Key, Data: j.Data,
		Trace: j.Trace, CreatedAt: j.CreatedAt,
		LeaseMS: millis(j.LeaseExpiresAt.Sub(j.AttemptedAt)),
	}
	if !j.DeadlineAt.IsZero() {
		w.DeadlineMS = max(millis(j.DeadlineAt.Sub(j.AttemptedAt)), 1)
	}
	if j.Origin != nil {
		w.Origin = &wire.Origin{ID: j.Origin.ID, Queue: j.Origin.Queue, Error: j.Origin.Error}
	}
	return w
}

// fromWire makes a running job whose lease and deadline count from sent.
func fromWire(w wire.Job, sent time.Time) *drover.RawJob {
	j := &drover.RawJob{
		ID: w.ID, Queue: w.Queue, State: drover.StateRunning, Data: w.Data, Priority: w.Priority,
		Attempt: w.Attempt, Failures: w.Failures, MaxAttempts: w.MaxAttempts, Key: w.Key,
		CreatedAt: w.CreatedAt, AttemptedAt: sent, LeaseExpiresAt: sent.Add(duration(w.LeaseMS)),
		Trace: w.Trace,
	}
	if w.DeadlineMS > 0 {
		j.DeadlineAt = sent.Add(duration(w.DeadlineMS))
	}
	if w.Origin != nil {
		j.Origin = &drover.Origin{ID: w.Origin.ID, Queue: w.Origin.Queue, Error: w.Origin.Error}
	}
	return j
}
