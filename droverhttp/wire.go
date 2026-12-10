// Package droverhttp serves drover's lease protocol over HTTP, and is a client of it, so
// that workers can lease jobs without a database connection.
//
// The protocol is specified by [Spec], an OpenAPI 3.1 document. Durations on the wire are
// whole milliseconds, which a client counts from when it sent the request, so its clock
// never has to agree with the server's.
package droverhttp

import (
	_ "embed"
	"encoding/json"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
)

// Spec is the protocol's OpenAPI 3.1 document.
//
//go:embed openapi.json
var Spec []byte

type fetchRequest struct {
	Limit int `json:"limit"`
}

type fetchResponse struct {
	Jobs []wireJob `json:"jobs"`
}

type wireJob struct {
	ID          uuid.UUID       `json:"id"`
	Queue       string          `json:"queue"`
	Attempt     int             `json:"attempt"`
	Failures    int             `json:"failures"`
	MaxAttempts int             `json:"max_attempts,omitempty"`
	Priority    int             `json:"priority"`
	Key         string          `json:"key,omitempty"`
	Data        json.RawMessage `json:"data"`
	Trace       json.RawMessage `json:"trace,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	LeaseMS     int64           `json:"lease_ms"`
	DeadlineMS  int64           `json:"deadline_ms,omitempty"`
	Origin      *wireOrigin     `json:"origin,omitempty"`
}

type wireOrigin struct {
	ID    uuid.UUID       `json:"id"`
	Queue string          `json:"queue"`
	Error json.RawMessage `json:"error,omitempty"`
}

type wireLease struct {
	Queue    string          `json:"queue"`
	ID       uuid.UUID       `json:"id"`
	Attempt  int             `json:"attempt"`
	Progress json.RawMessage `json:"progress,omitempty"`
}

type extendRequest struct {
	Leases []wireLease `json:"leases"`
}

type wireExtension struct {
	Queue      string    `json:"queue"`
	ID         uuid.UUID `json:"id"`
	Attempt    int       `json:"attempt"`
	Held       bool      `json:"held"`
	LeaseMS    int64     `json:"lease_ms"`
	DeadlineMS int64     `json:"deadline_ms,omitempty"`
}

type extendResponse struct {
	Leases []wireExtension `json:"leases"`
}

// settleRequest is the body of a settle, which names the attempt it settles.
type settleRequest interface{ attemptNumber() int }

func (r *completeRequest) attemptNumber() int { return r.Attempt }
func (r *failRequest) attemptNumber() int     { return r.Attempt }
func (r *releaseRequest) attemptNumber() int  { return r.Attempt }
func (r *cancelRequest) attemptNumber() int   { return r.Attempt }

type completeRequest struct {
	Attempt int             `json:"attempt"`
	Output  json.RawMessage `json:"output,omitempty"`
}

type failRequest struct {
	Attempt      int             `json:"attempt"`
	Error        json.RawMessage `json:"error,omitempty"`
	RetryAfterMS int64           `json:"retry_after_ms,omitempty"`
}

type releaseRequest struct {
	Attempt int   `json:"attempt"`
	DelayMS int64 `json:"delay_ms,omitempty"`
}

type cancelRequest struct {
	Attempt int             `json:"attempt"`
	Reason  json.RawMessage `json:"reason,omitempty"`
}

type depthResponse struct {
	Available int `json:"available"`
	Running   int `json:"running"`
}

// problem is an RFC 9457 problem detail. Code names the problem for clients.
type problem struct {
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail,omitempty"`
	Code   string `json:"code"`
}

// Problem codes.
const (
	codeBadRequest    = "bad_request"
	codeNotFound      = "not_found"
	codeTooLarge      = "too_large"
	codeForbidden     = "forbidden"
	codeQueueNotFound = "queue_not_found"
	codeLeaseLost     = "lease_lost"
	codeOverloaded    = "overloaded"
	codeInternal      = "internal"
)

func millis(d time.Duration) int64 { return d.Milliseconds() }

func duration(ms int64) time.Duration { return time.Duration(ms) * time.Millisecond }

func toWire(j *drover.RawJob) wireJob {
	w := wireJob{
		ID: j.ID, Queue: j.Queue, Attempt: j.Attempt, Failures: j.Failures,
		MaxAttempts: j.MaxAttempts, Priority: j.Priority, Key: j.Key, Data: j.Data,
		Trace: j.Trace, CreatedAt: j.CreatedAt,
		LeaseMS: millis(j.LeaseExpiresAt.Sub(j.AttemptedAt)),
	}
	if !j.DeadlineAt.IsZero() {
		w.DeadlineMS = max(millis(j.DeadlineAt.Sub(j.AttemptedAt)), 1)
	}
	if j.Origin != nil {
		w.Origin = &wireOrigin{ID: j.Origin.ID, Queue: j.Origin.Queue, Error: j.Origin.Error}
	}
	return w
}

// fromWire makes a running job whose lease and deadline count from sent.
func fromWire(w wireJob, sent time.Time) *drover.RawJob {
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
