// Package droverhttp serves drover's lease protocol over HTTP, and is a client of it, so
// that workers can lease jobs without a database connection.
//
// The protocol is specified by [Spec], an OpenAPI 3.1 document. A Handler validates every
// request against it with kin-openapi, and Client is generated from it by oapi-codegen. Durations on the wire are
// whole milliseconds, which a client counts from when it sent the request, so its clock
// never has to agree with the server's.
package droverhttp

import (
	"bytes"
	_ "embed"
	"time"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp/internal/wire"
)

//go:embed openapi.json
var spec []byte

// Spec returns the protocol's OpenAPI 3.1 document, for a host to republish or generate
// from.
func Spec() []byte { return bytes.Clone(spec) }

func millis(d time.Duration) int64 { return d.Milliseconds() }

func duration(ms int64) time.Duration { return time.Duration(ms) * time.Millisecond }

func toWire(j *drover.RawJob) wire.Job {
	w := wire.Job{
		ID: j.ID, Queue: j.Queue, Attempt: j.Attempt, Failures: j.Failures,
		MaxAttempts: j.MaxAttempts, Priority: j.Priority, Key: j.Key, Tags: j.Tags, Group: j.Group, Data: j.Data,
		Trace: j.Trace, CreatedAt: j.CreatedAt, DependsOn: j.DependsOn,
		LeaseMS: millis(j.LeaseExpiresAt.Sub(j.AttemptedAt)), Errors: errorsToWire(j.Errors), History: j.History,
	}
	if !j.DeadlineAt.IsZero() {
		w.DeadlineMS = max(millis(j.DeadlineAt.Sub(j.AttemptedAt)), 1)
	}
	if j.Origin != nil {
		w.Origin = &wire.Origin{ID: j.Origin.ID, Queue: j.Origin.Queue, Error: j.Origin.Error, Errors: errorsToWire(j.Origin.Errors)}
	}
	return w
}

func errorsToWire(errs []drover.AttemptError) []wire.AttemptError {
	var out []wire.AttemptError
	for _, e := range errs {
		out = append(out, wire.AttemptError{Attempt: e.Attempt, At: e.At, Worker: e.Worker, Error: e.Error})
	}
	return out
}

func errorsFromWire(errs []wire.AttemptError) []drover.AttemptError {
	var out []drover.AttemptError
	for _, e := range errs {
		out = append(out, drover.AttemptError{Attempt: e.Attempt, At: e.At, Worker: e.Worker, Error: e.Error})
	}
	return out
}

// fromWire makes a running job whose lease and deadline count from sent.
func fromWire(w wire.Job, sent time.Time) *drover.RawJob {
	j := &drover.RawJob{
		ID: w.ID, Queue: w.Queue, State: drover.StateRunning, Data: w.Data, Priority: w.Priority,
		Attempt: w.Attempt, Failures: w.Failures, MaxAttempts: w.MaxAttempts, Key: w.Key, Tags: w.Tags, Group: w.Group,
		CreatedAt: w.CreatedAt, AttemptedAt: sent, LeaseExpiresAt: sent.Add(duration(w.LeaseMS)),
		Trace: w.Trace, DependsOn: w.DependsOn, Errors: errorsFromWire(w.Errors), History: w.History,
	}
	if w.DeadlineMS > 0 {
		j.DeadlineAt = sent.Add(duration(w.DeadlineMS))
	}
	if w.Origin != nil {
		j.Origin = &drover.Origin{ID: w.Origin.ID, Queue: w.Origin.Queue, Error: w.Origin.Error, Errors: errorsFromWire(w.Origin.Errors)}
	}
	return j
}
