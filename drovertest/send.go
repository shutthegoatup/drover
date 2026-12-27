package drovertest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/sendspec"
)

// unique is how a job holds its dedupe key.
type unique struct {
	scope drover.UniqueScope
	slot  time.Time
}

type edge struct {
	job      uuid.UUID
	required bool
}

// Send sends a job as droverpg.Client.Send does, with the same options and the same errors.
// The job is ready at once unless sent to run later, in which case it stays scheduled:
// Memory does not schedule.
func (m *Memory) Send(_ context.Context, queue string, data any, opts ...drover.SendOption) (drover.Sent, error) {
	msg, err := sendspec.Resolve(drover.Message{Queue: queue, Data: data, Options: opts})
	if err != nil {
		return drover.Sent{}, err
	}
	sent, err := m.send([]sendspec.Message{msg})
	if err != nil {
		return drover.Sent{}, err
	}
	return sent[0], nil
}

// SendMany sends the jobs as droverpg.Client.SendMany does: all of them, or none.
func (m *Memory) SendMany(_ context.Context, msgs ...drover.Message) ([]drover.Sent, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	prepared, err := sendspec.ResolveMany(msgs)
	if err != nil {
		return nil, err
	}
	return m.send(prepared)
}

// GetJob returns a copy of the job with the id, or drover.ErrJobNotFound.
func (m *Memory) GetJob(_ context.Context, id uuid.UUID) (*drover.RawJob, error) {
	if j := m.Job(id); j != nil {
		return j, nil
	}
	return nil, fmt.Errorf("%w: %s", drover.ErrJobNotFound, id)
}

func (m *Memory) send(msgs []sendspec.Message) ([]drover.Sent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	batch := make(map[uuid.UUID]bool, len(msgs))
	for _, msg := range msgs {
		if err := m.exists(msg.Queue); err != nil {
			return nil, err
		}
		// A job that already has the id is a duplicate: those needing it see how it stands.
		if m.jobs[msg.ID] == nil {
			batch[msg.ID] = true
		}
	}
	for _, msg := range msgs {
		for _, d := range msg.Deps {
			if m.jobs[d.ID] == nil && !batch[d.ID] {
				return nil, fmt.Errorf("%w: job %s depends on %s", drover.ErrJobNotFound, msg.ID, d.ID)
			}
		}
	}
	now := time.Now()
	sent := make([]drover.Sent, len(msgs))
	var cancelled []*drover.RawJob
	for i, msg := range msgs {
		if msg.Debounce {
			sent[i] = m.debounce(msg, now)
			continue
		}
		var slot time.Time
		if msg.Scope == drover.UniquePeriod {
			slot = time.Unix(0, now.UnixNano()/int64(msg.Period)*int64(msg.Period))
		}
		var h *drover.RawJob
		if msg.Key != "" {
			h = m.holder(msg.Queue, msg.Key, slot)
		}
		if m.jobs[msg.ID] != nil || h != nil {
			sent[i] = m.duplicate(msg, h)
			continue
		}
		j := m.insert(msg, slot, now, batch)
		if j.State == drover.StateCancelled {
			cancelled = append(cancelled, j)
		}
		sent[i] = drover.Sent{ID: j.ID}
	}
	m.finished(cancelled, now)
	return sent, nil
}

// duplicate reports a send that added no job, naming the job that took its place as
// drover does: the one in its queue with its id, or else the key's holder h, if any. m.mu
// must be held.
func (m *Memory) duplicate(msg sendspec.Message, h *drover.RawJob) drover.Sent {
	if j := m.jobs[msg.ID]; j != nil && j.Queue == msg.Queue {
		return drover.Sent{ID: j.ID, Duplicate: true}
	}
	if h != nil {
		return drover.Sent{ID: h.ID, Duplicate: true}
	}
	return drover.Sent{Duplicate: true}
}

// holder returns the job holding the key in the queue's slot, as drover's unique index
// decides, or nil. m.mu must be held.
func (m *Memory) holder(queue, key string, slot time.Time) *drover.RawJob {
	for _, id := range m.order {
		j := m.jobs[id]
		u, ok := m.unique[id]
		if !ok || j.Queue != queue || j.Key != key || !u.slot.Equal(slot) {
			continue
		}
		var holds bool
		switch u.scope {
		case drover.UniqueQueued:
			holds = j.Attempt == 0 && (j.State == drover.StateScheduled || j.State == drover.StateAvailable)
		case drover.UniqueUnfinished:
			holds = j.State == drover.StateScheduled || j.State == drover.StateAvailable || j.State == drover.StateRunning
		case drover.UniquePeriod:
			holds = j.State != drover.StateCancelled
		}
		if holds {
			return j
		}
	}
	return nil
}

// debounce replaces the payload and group of the job holding the key until it is first
// claimed, or sends a new one. m.mu must be held.
func (m *Memory) debounce(msg sendspec.Message, now time.Time) drover.Sent {
	if h := m.holder(msg.Queue, msg.Key, time.Time{}); h != nil {
		if m.unique[h.ID].scope == drover.UniqueQueued {
			h.Data, h.Priority, h.MaxAttempts, h.Group = msg.Data, msg.Priority, msg.MaxAttempts, msg.Group
			h.RunAt = runAt(msg, now)
			h.State = readyAt(h.RunAt, now)
		}
		return drover.Sent{ID: h.ID, Duplicate: true}
	}
	if m.jobs[msg.ID] != nil {
		return m.duplicate(msg, nil)
	}
	msg.Scope = drover.UniqueQueued
	return drover.Sent{ID: m.insert(msg, time.Time{}, now, nil).ID}
}

// insert adds the job, waiting for the jobs it depends on that have not finished, and for
// those of its batch, which drover's insert cannot see yet. m.mu must be held.
func (m *Memory) insert(msg sendspec.Message, slot time.Time, now time.Time, batch map[uuid.UUID]bool) *drover.RawJob {
	j := &drover.RawJob{
		ID: msg.ID, Queue: msg.Queue, Data: msg.Data, Priority: msg.Priority,
		MaxAttempts: msg.MaxAttempts, Key: msg.Key, Group: msg.Group, RunAt: runAt(msg, now), CreatedAt: now,
	}
	j.State = readyAt(j.RunAt, now)
	var waits []drover.Dependency
	for _, d := range msg.Deps {
		j.DependsOn = append(j.DependsOn, d.ID)
		p := m.jobs[d.ID]
		switch {
		case p == nil || batch[d.ID] || !p.State.Finished():
			waits = append(waits, d)
		case p.State != drover.StateCompleted && d.Required && j.State != drover.StateCancelled:
			cancel(j, d.ID, now)
		}
	}
	if len(waits) > 0 && j.State != drover.StateCancelled {
		j.State = drover.StatePending
		m.waiting[j.ID] = len(waits)
		for _, d := range waits {
			m.dependents[d.ID] = append(m.dependents[d.ID], edge{job: j.ID, required: d.Required})
		}
	}
	if msg.Key != "" {
		m.unique[j.ID] = unique{scope: msg.Scope, slot: slot}
	}
	m.jobs[j.ID] = j
	m.order = append(m.order, j.ID)
	return j
}

// finished releases the jobs that waited for jobs, which have just finished, a generation
// at a time as drover does: each runs once nothing else holds it back, or is cancelled,
// naming the lowest id among those it needed to complete. m.mu must be held.
func (m *Memory) finished(jobs []*drover.RawJob, now time.Time) {
	for len(jobs) > 0 {
		var order []uuid.UUID
		met := map[uuid.UUID]int{}
		broken := map[uuid.UUID]uuid.UUID{}
		for _, j := range jobs {
			edges := m.dependents[j.ID]
			delete(m.dependents, j.ID)
			for _, e := range edges {
				if m.jobs[e.job].State != drover.StatePending {
					continue
				}
				if _, seen := met[e.job]; !seen {
					order = append(order, e.job)
					met[e.job] = 0
				}
				if e.required && j.State != drover.StateCompleted {
					if b, ok := broken[e.job]; !ok || bytes.Compare(j.ID[:], b[:]) < 0 {
						broken[e.job] = j.ID
					}
				} else {
					met[e.job]++
				}
			}
		}
		jobs = nil
		for _, id := range order {
			d := m.jobs[id]
			if b, ok := broken[id]; ok {
				delete(m.waiting, id)
				cancel(d, b, now)
				jobs = append(jobs, d)
				continue
			}
			if m.waiting[id] -= met[id]; m.waiting[id] == 0 {
				delete(m.waiting, id)
				d.State = readyAt(d.RunAt, now)
			}
		}
	}
}

func cancel(j *drover.RawJob, dependency uuid.UUID, now time.Time) {
	j.State, j.FinishedAt = drover.StateCancelled, now
	// Spaced as Postgres prints jsonb, so the error reads the same from either.
	msg, _ := json.Marshal(fmt.Sprintf("dependency %s did not complete", dependency))
	j.Error = json.RawMessage(`{"message": ` + string(msg) + `}`)
}

func runAt(msg sendspec.Message, now time.Time) time.Time {
	if msg.Absolute {
		return msg.RunAt
	}
	return now.Add(msg.Delay)
}

func readyAt(at, now time.Time) drover.State {
	if at.After(now) {
		return drover.StateScheduled
	}
	return drover.StateAvailable
}
