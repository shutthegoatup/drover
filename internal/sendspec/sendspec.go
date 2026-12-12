// Package sendspec carries drover's resolved send options to drovertest, which cannot read
// a drover.SendOption: its fields are unexported.
package sendspec

import (
	"encoding/json"
	"time"
	"uuid"
)

// Message is one job to send, validated and with its options resolved.
type Message struct {
	Queue string
	Data  json.RawMessage
	ID    uuid.UUID
	// RunAt applies when Absolute; otherwise the job is ready Delay after it is sent.
	RunAt       time.Time
	Absolute    bool
	Delay       time.Duration
	Priority    int
	MaxAttempts int
	Key         string
	// Scope is "queued", "unfinished" or "period" for a job with a Key.
	Scope    string
	Period   time.Duration
	Debounce bool
	Deps     []Dep
	Tags     []string
	Group    string
}

// Dep is a job a message waits for; Required unless sent with AfterFinished.
type Dep struct {
	ID       uuid.UUID
	Required bool
}

// Prepare validates msgs, a []drover.Message, as drover's Send does for one message when
// many is false, or as SendMany does. Package drover sets it in init: drover imports this
// package, so this package cannot import drover or name its types.
var Prepare func(msgs any, many bool) ([]Message, error) // msgs is a []drover.Message
