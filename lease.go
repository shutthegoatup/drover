package drover

import (
	"encoding/json"
	"time"
)

// Heartbeat extends a lease, and records the attempt's progress if Progress is set.
type Heartbeat struct {
	Lease    Lease
	Progress json.RawMessage
	// Log is the next chunk of what the attempt logged, numbered LogSeq from 0. It is kept
	// if the lease is still held and the job's queue keeps history, and kept once however
	// often a chunk is resent with its number. Invalid UTF-8 and NULs are replaced, and a
	// chunk is cut at MaxLogChunk bytes.
	Log    string
	LogSeq int
}

// MaxLogChunk is the most of a Heartbeat's Log that is kept.
const MaxLogChunk = 1 << 20

// Extension is the outcome of a heartbeat.
type Extension struct {
	Lease Lease
	// Held reports that the attempt still holds its job.
	Held bool
	// LeaseLeft is how long the lease now has, by the database's clock; zero unless Held.
	LeaseLeft time.Duration
	// DeadlineLeft is how long the attempt's time limit has; zero unless Held, or when the
	// queue has no time limit.
	DeadlineLeft time.Duration
}

// Failure says why an attempt failed.
type Failure struct {
	// Error is stored as the job's error; any JSON. ErrorJSON makes one from an error.
	Error json.RawMessage
	// RetryAfter, if positive, replaces the queue's retry delay.
	RetryAfter time.Duration
}

// ErrorJSON encodes err as {"message": err.Error()}.
func ErrorJSON(err error) json.RawMessage {
	raw, _ := json.Marshal(struct {
		Message string `json:"message"`
	}{err.Error()})
	return raw
}
