// Package sendspec resolves a send's options into the job to store, refusing what could
// never be sent, for every store that takes sends.
package sendspec

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/invalid"
	"github.com/shutthegoatup/drover/internal/payload"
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
	// Scope is empty for a job without a Key.
	Scope    drover.UniqueScope
	Period   time.Duration
	Debounce bool
	Deps     []drover.Dependency
	Group    string
}

// Resolve resolves msg as Send does.
func Resolve(msg drover.Message) (Message, error) {
	if msg.Queue == "" {
		return Message{}, invalid.Errorf("drover: empty queue name")
	}
	var o drover.SendOptions
	for _, opt := range msg.Options {
		opt(&o)
	}
	m := Message{
		Queue: msg.Queue, ID: o.ID, Delay: o.Delay, Priority: o.Priority,
		MaxAttempts: o.MaxAttempts, Debounce: o.Debounce,
	}
	if o.RunAt != nil {
		m.RunAt, m.Absolute = *o.RunAt, true
	}
	if o.Unique != nil {
		m.Key, m.Scope, m.Period = o.Unique.Key, o.Unique.Scope, o.Unique.Period
	}
	switch {
	case m.Priority < math.MinInt32 || m.Priority > math.MaxInt32:
		return Message{}, invalid.Errorf("drover: priority %d out of range", m.Priority)
	case m.MaxAttempts < 0 || m.MaxAttempts > math.MaxInt32:
		return Message{}, invalid.Errorf("drover: MaxAttempts %d out of range", m.MaxAttempts)
	case o.Unique != nil && m.Key == "":
		return Message{}, invalid.Errorf("drover: empty dedupe key")
	case o.Unique != nil && m.Scope != drover.UniquePeriod && m.Scope != drover.UniqueQueued && m.Scope != drover.UniqueUnfinished:
		return Message{}, invalid.Errorf("drover: unknown unique scope %q", m.Scope)
	case m.Debounce && m.Scope != drover.UniqueQueued:
		return Message{}, invalid.Errorf("drover: a debounce needs a key held while queued")
	case m.Scope == drover.UniquePeriod && m.Period <= 0:
		return Message{}, invalid.Errorf("drover: UniqueFor needs a positive period")
	case len(o.Dependencies) > 0 && m.Key != "":
		return Message{}, invalid.Errorf("drover: a job that depends on others cannot hold a dedupe key")
	}
	if o.Group != nil {
		if err := CheckGroup(*o.Group); err != nil {
			return Message{}, invalid.Errorf("drover: %w", err)
		}
		m.Group = *o.Group
	}
	if m.ID == (uuid.UUID{}) {
		m.ID = uuid.NewV7()
	}
	var err error
	if m.Deps, err = mergeDeps(m.ID, o.Dependencies); err != nil {
		return Message{}, err
	}
	if m.Data, err = payload.Encode(msg.Data); err != nil {
		return Message{}, invalid.Errorf("drover: encoding data for %q: %w", msg.Queue, err)
	}
	return m, nil
}

// ResolveMany resolves msgs as SendMany does.
func ResolveMany(msgs []drover.Message) ([]Message, error) {
	batch := make([]Message, len(msgs))
	byID := make(map[uuid.UUID]*Message, len(msgs))
	for i, msg := range msgs {
		m, err := Resolve(msg)
		if err != nil {
			return nil, err
		}
		if m.Debounce {
			return nil, invalid.Errorf("drover: SendMany cannot debounce; use Send")
		}
		if byID[m.ID] != nil {
			return nil, invalid.Errorf("drover: id %s is sent twice", m.ID)
		}
		batch[i] = m
		byID[m.ID] = &batch[i]
	}
	if err := checkBatchDeps(batch, byID); err != nil {
		return nil, err
	}
	return batch, nil
}

// checkBatchDeps refuses dependencies within a batch that could never be met: on a job
// that may turn out to be a duplicate, or in a cycle.
func checkBatchDeps(batch []Message, byID map[uuid.UUID]*Message) error {
	for _, m := range batch {
		for _, d := range m.Deps {
			if p := byID[d.ID]; p != nil && p.Key != "" {
				return invalid.Errorf("drover: job %s depends on job %s in the same batch, which holds a dedupe key", m.ID, d.ID)
			}
		}
	}
	const (
		unvisited = iota
		visiting
		done
	)
	mark := make(map[uuid.UUID]int, len(batch))
	var visit func(id uuid.UUID) error
	visit = func(id uuid.UUID) error {
		switch mark[id] {
		case visiting:
			return invalid.Errorf("drover: job %s depends on itself through jobs in the same batch", id)
		case done:
			return nil
		}
		mark[id] = visiting
		for _, d := range byID[id].Deps {
			if byID[d.ID] != nil {
				if err := visit(d.ID); err != nil {
					return err
				}
			}
		}
		mark[id] = done
		return nil
	}
	for _, m := range batch {
		if err := visit(m.ID); err != nil {
			return err
		}
	}
	return nil
}

const maxGroupLen = 128

// CheckGroup returns an error saying what is wrong with a group set by Group, or nil.
func CheckGroup(g string) error {
	switch {
	case g == "":
		return errors.New("an empty group")
	case len(g) > maxGroupLen:
		return fmt.Errorf("group %.20q... is longer than %d bytes", g, maxGroupLen)
	case !utf8.ValidString(g) || strings.ContainsRune(g, 0):
		return fmt.Errorf("group %q is not text Postgres can store", g)
	}
	return nil
}

// mergeDeps folds repeated ids into one dependency, required if any of them was.
func mergeDeps(self uuid.UUID, deps []drover.Dependency) ([]drover.Dependency, error) {
	var out []drover.Dependency
	at := make(map[uuid.UUID]int, len(deps))
	for _, d := range deps {
		switch i, seen := at[d.ID]; {
		case d.ID == self:
			return nil, invalid.Errorf("drover: job %s depends on itself", self)
		case d.ID == (uuid.UUID{}):
			return nil, invalid.Errorf("drover: depends on the zero id")
		case seen:
			out[i].Required = out[i].Required || d.Required
		default:
			at[d.ID] = len(out)
			out = append(out, d)
		}
	}
	return out, nil
}
