package drovertest

import (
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
	scope string
	slot  time.Time
}

type edge struct {
	job      uuid.UUID
	required bool
}

// Send sends a job as drover.Client.Send does, with the same options and the same errors.
// The job is ready at once unless sent to run later, in which case it stays scheduled:
// Memory does not schedule.
func (m *Memory) Send(_ context.Context, queue string, data any, opts ...drover.SendOption) (drover.Sent, error) {
	msgs, err := sendspec.Prepare([]drover.Message{{Queue: queue, Data: data, Options: opts}}, false)
	if err != nil {
		return drover.Sent{}, err
	}
	sent, err := m.send(msgs)
	if err != nil {
		return drover.Sent{}, err
	}
	return sent[0], nil
}

// SendMany sends the jobs as drover.Client.SendMany does: all of them, or none.
func (m *Memory) SendMany(_ context.Context, msgs ...drover.Message) ([]drover.Sent, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	prepared, err := sendspec.Prepare(msgs, true)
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
		batch[msg.ID] = true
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
	var cancelled []uuid.UUID
	for i, msg := range msgs {
		if msg.Debounce {
			sent[i] = m.debounce(msg, now)
			continue
		}
		if j := m.jobs[msg.ID]; j != nil {
			sent[i] = duplicateOf(j, msg.Queue)
			continue
		}
		var slot time.Time
		if msg.Scope == "period" {
			slot = time.Unix(0, now.UnixNano()/int64(msg.Period)*int64(msg.Period))
		}
		if msg.Key != "" {
			if h := m.holder(msg.Queue, msg.Key, slot); h != nil {
				sent[i] = drover.Sent{ID: h.ID, Duplicate: true}
				continue
			}
		}
		j := m.insert(msg, slot, now)
		if j.State == drover.StateCancelled {
			cancelled = append(cancelled, j.ID)
		}
		sent[i] = drover.Sent{ID: j.ID}
	}
	for _, id := range cancelled {
		m.finished(m.jobs[id], now)
	}
	return sent, nil
}

// duplicateOf reports a send whose id j has, naming j only if it is in the send's queue.
func duplicateOf(j *drover.RawJob, queue string) drover.Sent {
	if j.Queue != queue {
		return drover.Sent{Duplicate: true}
	}
	return drover.Sent{ID: j.ID, Duplicate: true}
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
		case "queued":
			holds = j.Attempt == 0 && (j.State == drover.StateScheduled || j.State == drover.StateAvailable)
		case "unfinished":
			holds = j.State == drover.StateScheduled || j.State == drover.StateAvailable || j.State == drover.StateRunning
		case "period":
			holds = j.State != drover.StateCancelled
		}
		if holds {
			return j
		}
	}
	return nil
}

// debounce replaces the payload of the job holding the key until it is first claimed, or
// sends a new one. m.mu must be held.
func (m *Memory) debounce(msg sendspec.Message, now time.Time) drover.Sent {
	if h := m.holder(msg.Queue, msg.Key, time.Time{}); h != nil {
		if m.unique[h.ID].scope == "queued" {
			h.Data, h.Priority, h.MaxAttempts = msg.Data, msg.Priority, msg.MaxAttempts
			h.RunAt = runAt(msg, now)
			h.State = readyAt(h.RunAt, now)
		}
		return drover.Sent{ID: h.ID, Duplicate: true}
	}
	if j := m.jobs[msg.ID]; j != nil {
		return duplicateOf(j, msg.Queue)
	}
	msg.Scope = "queued"
	return drover.Sent{ID: m.insert(msg, time.Time{}, now).ID}
}

// insert adds the job, waiting for the jobs it depends on that have not finished. m.mu
// must be held.
func (m *Memory) insert(msg sendspec.Message, slot time.Time, now time.Time) *drover.RawJob {
	j := &drover.RawJob{
		ID: msg.ID, Queue: msg.Queue, Data: msg.Data, Priority: msg.Priority,
		MaxAttempts: msg.MaxAttempts, Key: msg.Key, RunAt: runAt(msg, now), CreatedAt: now,
	}
	j.State = readyAt(j.RunAt, now)
	var waits []sendspec.Dep
	for _, d := range msg.Deps {
		j.DependsOn = append(j.DependsOn, d.ID)
		p := m.jobs[d.ID]
		switch {
		case p == nil || !p.State.Finished():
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

// finished releases the jobs that waited for j, which has just finished: each runs once
// nothing else holds it back, or is cancelled if it needed j to complete. m.mu must be
// held.
func (m *Memory) finished(j *drover.RawJob, now time.Time) {
	edges := m.dependents[j.ID]
	delete(m.dependents, j.ID)
	for _, e := range edges {
		d := m.jobs[e.job]
		if d.State != drover.StatePending {
			continue
		}
		if e.required && j.State != drover.StateCompleted {
			delete(m.waiting, d.ID)
			cancel(d, j.ID, now)
			m.finished(d, now)
			continue
		}
		if m.waiting[d.ID]--; m.waiting[d.ID] == 0 {
			delete(m.waiting, d.ID)
			d.State = readyAt(d.RunAt, now)
		}
	}
}

func cancel(j *drover.RawJob, dependency uuid.UUID, now time.Time) {
	j.State, j.FinishedAt = drover.StateCancelled, now
	j.Error, _ = json.Marshal(map[string]string{"message": fmt.Sprintf("dependency %s did not complete", dependency)})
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
