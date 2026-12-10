package drover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"uuid"

	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

// A SendOption sets how a job is sent.
type SendOption func(*sendOptions)

type sendOptions struct {
	id          uuid.UUID
	runAt       time.Time
	absolute    bool
	delay       time.Duration
	priority    int
	maxAttempts int
	key         string
	scope       dbsqlc.UniqueScope
	period      time.Duration
	debounce    bool
}

// ID gives the job an id chosen up front, so the sender can record it first. Sending a job
// whose id exists already is a duplicate. By default each job gets a new UUIDv7.
func ID(id uuid.UUID) SendOption { return func(o *sendOptions) { o.id = id } }

// At makes the job ready at t.
func At(t time.Time) SendOption {
	return func(o *sendOptions) { o.runAt, o.absolute = t, true }
}

// After makes the job ready d from now, by the database's clock.
func After(d time.Duration) SendOption {
	return func(o *sendOptions) { o.delay, o.absolute = d, false }
}

// Priority orders ready jobs: higher runs first. Default 0.
func Priority(p int) SendOption { return func(o *sendOptions) { o.priority = p } }

// MaxAttempts overrides the queue's MaxAttempts for this job.
func MaxAttempts(n int) SendOption { return func(o *sendOptions) { o.maxAttempts = n } }

// UniqueFor makes the job a duplicate of any job sent with the key in the same period,
// counted in fixed slots from the Unix epoch, unless that job was cancelled. The key holds
// while that job is kept, so the queue's Retention should be longer than period.
func UniqueFor(key string, period time.Duration) SendOption {
	return unique(key, dbsqlc.UniqueScopePeriod, period, false)
}

// UniqueWhileQueued makes the job a duplicate of a job with the key that no worker has
// claimed yet.
func UniqueWhileQueued(key string) SendOption {
	return unique(key, dbsqlc.UniqueScopeQueued, 0, false)
}

// UniqueWhileUnfinished makes the job a duplicate of a job with the key that has not
// finished.
func UniqueWhileUnfinished(key string) SendOption {
	return unique(key, dbsqlc.UniqueScopeUnfinished, 0, false)
}

// Debounce replaces the payload, priority and run time of the job with the key that no
// worker has claimed yet, or sends a new one. Combined with After, the newest payload runs
// once the sends stop for that long.
func Debounce(key string) SendOption {
	return unique(key, dbsqlc.UniqueScopeQueued, 0, true)
}

func unique(key string, scope dbsqlc.UniqueScope, period time.Duration, debounce bool) SendOption {
	return func(o *sendOptions) {
		o.key, o.scope, o.period, o.debounce = key, scope, period, debounce
	}
}

// Sent is the outcome of sending one job.
type Sent struct {
	// ID is the job's id. For a debounced send that replaced a waiting job, it is that
	// job's id; for any other duplicate it is the zero UUID.
	ID uuid.UUID
	// Duplicate reports that no new job was created.
	Duplicate bool
}

// Message is one job for SendMany.
type Message struct {
	Queue   string
	Data    any
	Options []SendOption
}

// Send sends a job to the queue. Data is encoded as JSON, unless it is a json.RawMessage.
func (c *Client) Send(ctx context.Context, queue string, data any, opts ...SendOption) (Sent, error) {
	m, err := c.message(Message{Queue: queue, Data: data, Options: opts})
	if err != nil {
		return Sent{}, err
	}
	trace := c.traceOf(ctx)
	if m.opts.debounce {
		return c.debounce(ctx, m, trace)
	}
	sent, err := c.insert(ctx, []prepared{m}, trace)
	if err != nil {
		return Sent{}, err
	}
	return sent[0], nil
}

// SendMany sends the jobs in one statement: all of them, or none if a queue is missing.
// Debounce is not supported here; use Send.
func (c *Client) SendMany(ctx context.Context, msgs ...Message) ([]Sent, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	batch := make([]prepared, len(msgs))
	seen := make(map[uuid.UUID]bool, len(msgs))
	for i, msg := range msgs {
		m, err := c.message(msg)
		if err != nil {
			return nil, err
		}
		if m.opts.debounce {
			return nil, errors.New("drover: SendMany cannot debounce; use Send")
		}
		if seen[m.opts.id] {
			return nil, fmt.Errorf("drover: id %s is sent twice", m.opts.id)
		}
		seen[m.opts.id] = true
		batch[i] = m
	}
	return c.insert(ctx, batch, c.traceOf(ctx))
}

type prepared struct {
	queue string
	data  []byte
	opts  sendOptions
}

func (c *Client) message(msg Message) (prepared, error) {
	if msg.Queue == "" {
		return prepared{}, errors.New("drover: empty queue name")
	}
	var o sendOptions
	for _, opt := range msg.Options {
		opt(&o)
	}
	switch {
	case o.priority < math.MinInt32 || o.priority > math.MaxInt32:
		return prepared{}, fmt.Errorf("drover: priority %d out of range", o.priority)
	case o.maxAttempts < 0 || o.maxAttempts > math.MaxInt32:
		return prepared{}, fmt.Errorf("drover: MaxAttempts %d out of range", o.maxAttempts)
	case o.scope != "" && o.key == "":
		return prepared{}, errors.New("drover: empty dedupe key")
	case o.scope == dbsqlc.UniqueScopePeriod && o.period <= 0:
		return prepared{}, errors.New("drover: UniqueFor needs a positive period")
	}
	if o.id == (uuid.UUID{}) {
		o.id = uuid.NewV7()
	}
	data, err := encode(msg.Data)
	if err != nil {
		return prepared{}, fmt.Errorf("drover: encoding data for %q: %w", msg.Queue, err)
	}
	return prepared{queue: msg.Queue, data: data, opts: o}, nil
}

func encode(v any) ([]byte, error) {
	if raw, ok := v.(json.RawMessage); ok {
		if raw == nil {
			return []byte("null"), nil
		}
		if !json.Valid(raw) {
			return nil, errors.New("invalid JSON")
		}
		return raw, nil
	}
	return json.Marshal(v)
}

func (c *Client) traceOf(ctx context.Context) []byte {
	if c.trace == nil {
		return nil
	}
	return c.trace(ctx)
}

func (c *Client) insert(ctx context.Context, batch []prepared, trace []byte) ([]Sent, error) {
	arg := dbsqlc.InsertJobsParams{Now: c.clock()}
	for _, m := range batch {
		o := m.opts
		arg.ID = append(arg.ID, o.id)
		arg.Queue = append(arg.Queue, m.queue)
		arg.Priority = append(arg.Priority, int32(o.priority))
		arg.Data = append(arg.Data, m.data)
		arg.RunAt = append(arg.RunAt, o.runAt)
		arg.Absolute = append(arg.Absolute, o.absolute)
		arg.Delay = append(arg.Delay, o.delay)
		arg.MaxAttempts = append(arg.MaxAttempts, int32(o.maxAttempts))
		arg.Key = append(arg.Key, o.key)
		arg.UniqueScope = append(arg.UniqueScope, string(o.scope))
		arg.UniquePeriod = append(arg.UniquePeriod, o.period)
		arg.Trace = append(arg.Trace, trace)
	}
	rows, err := c.queries.InsertJobs(ctx, c.conn(), arg)
	if err != nil {
		return nil, err
	}
	byID := make(map[uuid.UUID]dbsqlc.InsertJobsRow, len(rows))
	for _, r := range rows {
		if !r.QueueExists {
			return nil, fmt.Errorf("%w: %q", ErrQueueNotFound, queueOf(batch, r.ID))
		}
		byID[r.ID] = r
	}
	sent := make([]Sent, len(batch))
	for i, m := range batch {
		if byID[m.opts.id].Inserted {
			sent[i] = Sent{ID: m.opts.id}
		} else {
			sent[i] = Sent{Duplicate: true}
		}
	}
	return sent, nil
}

func queueOf(batch []prepared, id uuid.UUID) string {
	for _, m := range batch {
		if m.opts.id == id {
			return m.queue
		}
	}
	return ""
}

func (c *Client) debounce(ctx context.Context, m prepared, trace []byte) (Sent, error) {
	o := m.opts
	var maxAttempts *int32
	if o.maxAttempts > 0 {
		n := int32(o.maxAttempts)
		maxAttempts = &n
	}
	r, err := c.queries.DebounceJob(ctx, c.conn(), dbsqlc.DebounceJobParams{
		Queue:       m.queue,
		Now:         c.clock(),
		ID:          o.id,
		Priority:    int32(o.priority),
		Data:        m.data,
		MaxAttempts: maxAttempts,
		Key:         o.key,
		Trace:       trace,
		Absolute:    o.absolute,
		RunAt:       o.runAt,
		Delay:       o.delay,
	})
	switch {
	case pgCode(err) == uniqueViolation:
		// The key's conflict is handled in SQL; this is a job with the same id.
		return Sent{Duplicate: true}, nil
	case err != nil:
		return Sent{}, err
	case !r.QueueExists:
		return Sent{}, fmt.Errorf("%w: %q", ErrQueueNotFound, m.queue)
	case r.ID == o.id:
		return Sent{ID: o.id}, nil
	default:
		return Sent{ID: r.ID, Duplicate: true}, nil
	}
}
