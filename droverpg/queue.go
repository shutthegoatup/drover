package droverpg

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/invalid"
	"github.com/shutthegoatup/drover/internal/pgdb"
)

// QueueConfig is a queue's settings. A zero field takes the client's default
// (Config.QueueDefaults), and failing that drover's, given below. Where a negative value
// means something, the field says so.
type QueueConfig struct {
	// MaxAttempts is how many attempts may fail before the job fails for good. Default 5.
	// Attempts released unfinished, at shutdown or by snoozing, do not count.
	MaxAttempts int

	// RetryDelay is the wait after a failed attempt. Default 10s. Negative retries at once.
	RetryDelay time.Duration

	// Backoff says how the wait grows with each failure. Default Exponential.
	Backoff Backoff

	// RetryDelayMax caps the wait. Default 1h. Negative: no cap.
	RetryDelayMax time.Duration

	// Lease is how long an attempt holds its job without a heartbeat. Default 1m.
	Lease time.Duration

	// TimeLimit bounds an attempt however often it heartbeats. Default none. Negative: none.
	TimeLimit time.Duration

	// Retention is how long a finished job is kept. Default 7 days. Negative keeps it.
	Retention time.Duration

	// DeadLetter names a queue that gets a copy of each job whose attempts run out.
	DeadLetter string

	// MaxRunning bounds how many of the queue's jobs run at once across every worker.
	// Default no limit. Negative: no limit.
	MaxRunning int

	// MaxRunningPerGroup bounds how many of the queue's jobs sent with the same Group run at
	// once across every worker; 1 runs each group's jobs one at a time. Jobs without a group
	// are not bounded by it, though MaxRunning still bounds them with the rest. Default no
	// limit. Negative: no limit.
	//
	// Within a group, jobs start in the order the queue serves them, highest priority first
	// and then by run time; a retried job rejoins that order when it is ready again, so a
	// later one of its group can start while it waits. Fetch takes the groups in turn rather
	// than comparing priorities across them, so a backlog in one cannot hold back the others,
	// and its cost grows with the jobs it takes and the groups it finds at their limit, not
	// with the jobs waiting. Like MaxRunning, the limit counts leases: a job whose lease ran
	// out no longer counts, though its handler may still run. The fetches of a drover from
	// before MaxRunningPerGroup, as during a rolling deploy, ignore it.
	MaxRunningPerGroup int

	// RateLimit bounds how many of the queue's jobs start in any RatePeriod across every
	// worker: in no span of time RatePeriod long do more than RateLimit start. Each attempt
	// counts as it starts, retries too, however it ends: one released, snoozed or whose lease
	// ran out still counts. A start goes on counting for up to a sixtieth of RatePeriod past
	// the period, since starts are kept in slots that wide; so a queue kept busy starts
	// RateLimit jobs in a little over each RatePeriod, never more. Default no limit.
	// Negative: no limit.
	//
	// A fetch from a queue at its rate takes fewer jobs, or none, and a worker that finds
	// none waits PollInterval, then up to PollIntervalMax, before it tries again. Like
	// MaxRunning, fetches from the queue take its row lock in turn, and each that takes jobs
	// writes the queue's row; its cost does not grow with the jobs waiting. The fetches of a
	// drover from before RateLimit, as during a rolling deploy, ignore it and are not counted.
	RateLimit int

	// RatePeriod is the span of time RateLimit counts starts in, at least a millisecond. It
	// must be set with RateLimit. Changing it leaves the starts already counted as they are.
	RatePeriod time.Duration

	// History keeps a record of each of a job's attempts, read with Client.Attempts: when
	// it started and ended, how, on which worker, and its error. It costs a row written as
	// each attempt ends. Set in either this config or the client's QueueDefaults.
	History bool
}

// Backoff is how the wait after a failed attempt grows.
type Backoff int

const (
	// Exponential doubles the wait with each failure, adding up to as much again at random.
	Exponential Backoff = iota + 1

	// Constant waits RetryDelay every time.
	Constant
)

var builtinQueueDefaults = QueueConfig{
	MaxAttempts:   5,
	RetryDelay:    10 * time.Second,
	Backoff:       Exponential,
	RetryDelayMax: time.Hour,
	Lease:         time.Minute,
	TimeLimit:     -1,
	Retention:     7 * 24 * time.Hour,
}

// resolve fills cfg's zero fields from defaults and checks the result.
func (cfg QueueConfig) resolve(defaults QueueConfig) (QueueConfig, error) {
	fill := func(v *time.Duration, d time.Duration) {
		if *v == 0 {
			*v = d
		}
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = defaults.MaxAttempts
	}
	if cfg.Backoff == 0 {
		cfg.Backoff = defaults.Backoff
	}
	fill(&cfg.RetryDelay, defaults.RetryDelay)
	fill(&cfg.RetryDelayMax, defaults.RetryDelayMax)
	fill(&cfg.Lease, defaults.Lease)
	fill(&cfg.TimeLimit, defaults.TimeLimit)
	fill(&cfg.Retention, defaults.Retention)
	if cfg.DeadLetter == "" {
		cfg.DeadLetter = defaults.DeadLetter
	}
	if cfg.MaxRunning == 0 {
		cfg.MaxRunning = defaults.MaxRunning
	}
	if cfg.MaxRunningPerGroup == 0 {
		cfg.MaxRunningPerGroup = defaults.MaxRunningPerGroup
	}
	if cfg.RateLimit == 0 {
		cfg.RateLimit = defaults.RateLimit
	}
	fill(&cfg.RatePeriod, defaults.RatePeriod)
	cfg.History = cfg.History || defaults.History
	switch {
	case cfg.MaxAttempts < 0:
		return cfg, errors.New("negative MaxAttempts")
	case cfg.MaxAttempts > math.MaxInt32:
		return cfg, fmt.Errorf("MaxAttempts exceeds %d", math.MaxInt32)
	case cfg.MaxRunning > math.MaxInt32:
		return cfg, fmt.Errorf("MaxRunning exceeds %d", math.MaxInt32)
	case cfg.MaxRunningPerGroup > math.MaxInt32:
		return cfg, fmt.Errorf("MaxRunningPerGroup exceeds %d", math.MaxInt32)
	case cfg.RateLimit > math.MaxInt32:
		return cfg, fmt.Errorf("RateLimit exceeds %d", math.MaxInt32)
	case cfg.Backoff < 0 || cfg.Backoff > Constant:
		return cfg, fmt.Errorf("unknown Backoff %d", cfg.Backoff)
	case cfg.Lease < 0:
		return cfg, errors.New("negative Lease")
	case cfg.RateLimit > 0 && cfg.RatePeriod < time.Millisecond:
		return cfg, fmt.Errorf("RateLimit needs a RatePeriod of at least 1ms, not %v", cfg.RatePeriod)
	}
	return cfg, nil
}

// QueueInfo is a queue as stored.
type QueueInfo struct {
	Name      string
	Config    QueueConfig
	CreatedAt time.Time
	UpdatedAt time.Time
	// PausedAt is when PauseQueue paused the queue; zero while it is not paused.
	PausedAt time.Time
}

// DeclareQueue creates the queue, or updates its settings if it exists. Settings are read
// when they apply, so a change reaches the queue's jobs already waiting. A name may be any
// text but empty, "." or "..", which could not travel as a URL path segment.
func (c *Client) DeclareQueue(ctx context.Context, name string, cfg QueueConfig) error {
	switch name {
	case "", ".", "..":
		return invalid.Errorf("drover: invalid queue name %q", name)
	}
	if cfg.DeadLetter == name {
		return invalid.Errorf("drover: queue %q cannot be its own dead-letter queue", name)
	}
	cfg, err := cfg.resolve(c.defaults)
	if err != nil {
		return invalid.Errorf("drover: queue %q: %w", name, err)
	}
	if cfg.DeadLetter == name {
		cfg.DeadLetter = ""
	}
	err = c.queries.DeclareQueue(ctx, c.conn(), dbsqlc.DeclareQueueParams{
		Name:               name,
		MaxAttempts:        int32(cfg.MaxAttempts),
		RetryDelay:         max(cfg.RetryDelay, 0),
		RetryBackoff:       cfg.Backoff == Exponential,
		RetryDelayMax:      positive(cfg.RetryDelayMax),
		Lease:              cfg.Lease,
		TimeLimit:          positive(cfg.TimeLimit),
		Retention:          nonNegative(cfg.Retention),
		DeadLetter:         nonEmpty(cfg.DeadLetter),
		MaxRunning:         positiveInt(cfg.MaxRunning),
		MaxRunningPerGroup: positiveInt(cfg.MaxRunningPerGroup),
		RateLimit:          positiveInt(cfg.RateLimit),
		RatePeriod:         ratePeriod(cfg),
		History:            cfg.History,
		Now:                c.clock(),
	})
	if pgCode(err) == foreignKeyViolation {
		return fmt.Errorf("%w: dead-letter queue %q of %q", drover.ErrQueueNotFound, cfg.DeadLetter, name)
	}
	return err
}

// Queue returns the queue's settings.
func (c *Client) Queue(ctx context.Context, name string) (*QueueInfo, error) {
	q, err := c.queries.GetQueue(ctx, c.conn(), name)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: %q", drover.ErrQueueNotFound, name)
	}
	if err != nil {
		return nil, err
	}
	return queueInfo(q), nil
}

// Queues returns every queue, by name.
func (c *Client) Queues(ctx context.Context) ([]*QueueInfo, error) {
	const page = 1000
	var all []*QueueInfo
	after := ""
	for {
		rows, err := c.queries.ListQueues(ctx, c.conn(), dbsqlc.ListQueuesParams{After: after, Max: page})
		if err != nil {
			return nil, err
		}
		for _, q := range rows {
			all = append(all, queueInfo(q))
		}
		if len(rows) < page {
			return all, nil
		}
		after = rows[len(rows)-1].Name
	}
}

// PauseQueue stops every worker fetching the queue's jobs until ResumeQueue: Fetch claims
// none of them, whichever client or HTTP server it reaches. Jobs already running go on and
// settle as usual, sends are still accepted, and the supervisor still promotes, expires,
// fires schedules and retains as before. A pause is the queue's state, not its config, so
// DeclareQueue leaves it as it is. Pausing a paused queue keeps the time it was first paused.
// The claims of a drover from before PauseQueue, as during a rolling deploy, ignore a pause.
func (c *Client) PauseQueue(ctx context.Context, name string) error {
	n, err := c.queries.PauseQueue(ctx, c.conn(), dbsqlc.PauseQueueParams{Name: name, Now: c.clock()})
	if err == nil && n == 0 {
		err = fmt.Errorf("%w: %q", drover.ErrQueueNotFound, name)
	}
	return err
}

// ResumeQueue lets workers fetch the queue's jobs again after PauseQueue. Each worker finds
// them at its next poll.
func (c *Client) ResumeQueue(ctx context.Context, name string) error {
	n, err := c.queries.ResumeQueue(ctx, c.conn(), name)
	if err == nil && n == 0 {
		err = fmt.Errorf("%w: %q", drover.ErrQueueNotFound, name)
	}
	return err
}

// DeleteQueue deletes the queue and all its jobs, which costs time in proportion to the
// number of jobs. Stop sending to the queue first: a job sent while it is deleted can be
// left behind. Jobs elsewhere that waited for one of its unfinished jobs are released as if
// it had been cancelled.
func (c *Client) DeleteQueue(ctx context.Context, name string) error {
	return c.conn().InTx(ctx, func(tx pgdb.Conn) error {
		n, err := c.queries.DeleteQueue(ctx, tx, name)
		if pgCode(err) == foreignKeyViolation {
			return fmt.Errorf("%w: %q", ErrQueueInUse, name)
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("%w: %q", drover.ErrQueueNotFound, name)
		}
		finished, err := c.queries.FinishedDependenciesOfQueue(ctx, tx, name)
		if err != nil {
			return err
		}
		if err := c.releaseDependents(ctx, tx, finished); err != nil {
			return err
		}
		unfinished, err := c.queries.DeleteQueueJobs(ctx, tx, name)
		if err != nil {
			return err
		}
		return c.releaseDependents(ctx, tx, unfinished)
	})
}

func queueInfo(q dbsqlc.Queue) *QueueInfo {
	cfg := QueueConfig{
		MaxAttempts:   int(q.MaxAttempts),
		RetryDelay:    cmp.Or(q.RetryDelay, -1),
		Backoff:       Constant,
		RetryDelayMax: orNegative(q.RetryDelayMax),
		Lease:         q.Lease,
		TimeLimit:     orNegative(q.TimeLimit),
		Retention:     orNegative(q.Retention),
		DeadLetter:    deref(q.DeadLetter),
		History:       q.History,
	}
	if q.RetryBackoff {
		cfg.Backoff = Exponential
	}
	cfg.MaxRunning, cfg.MaxRunningPerGroup = -1, -1
	if q.MaxRunning != nil {
		cfg.MaxRunning = int(*q.MaxRunning)
	}
	if q.MaxRunningPerGroup != nil {
		cfg.MaxRunningPerGroup = int(*q.MaxRunningPerGroup)
	}
	cfg.RateLimit = -1
	if q.RateLimit != nil && q.RatePeriod != nil {
		cfg.RateLimit, cfg.RatePeriod = int(*q.RateLimit), *q.RatePeriod
	}
	return &QueueInfo{Name: q.Name, Config: cfg, CreatedAt: q.CreatedAt, UpdatedAt: q.UpdatedAt, PausedAt: deref(q.PausedAt)}
}

func positive(d time.Duration) *time.Duration {
	if d <= 0 {
		return nil
	}
	return &d
}

// ratePeriod is the period to store: none without a limit, which the schema requires.
func ratePeriod(cfg QueueConfig) *time.Duration {
	if cfg.RateLimit <= 0 {
		return nil
	}
	return &cfg.RatePeriod
}

func nonNegative(d time.Duration) *time.Duration {
	if d < 0 {
		return nil
	}
	return &d
}

func positiveInt(n int) *int32 {
	if n <= 0 {
		return nil
	}
	v := int32(n)
	return &v
}

func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func orNegative(d *time.Duration) time.Duration {
	if d == nil {
		return -1
	}
	return *d
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}
