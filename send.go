package drover

import (
	"time"
	"uuid"
)

// A SendOption sets how a job is sent.
type SendOption func(*SendOptions)

// SendOptions is what a send's options add up to, for a store that takes sends to read.
// Senders use the options themselves.
type SendOptions struct {
	ID uuid.UUID
	// RunAt is the time given to At. Nil, the job is ready Delay after it is sent.
	RunAt       *time.Time
	Delay       time.Duration
	Priority    int
	MaxAttempts int
	Unique      *Unique
	// Debounce makes the job replace the one holding Unique's key, whose scope must be
	// UniqueQueued.
	Debounce     bool
	Dependencies []Dependency
	// Group is nil unless Group was given.
	Group *string
}

// Unique is a job's dedupe key, and which jobs that hold it make the job a duplicate.
type Unique struct {
	Key   string
	Scope UniqueScope
	// Period is the length of a slot of UniquePeriod.
	Period time.Duration
}

// UniqueScope says while when a job holds its dedupe key.
type UniqueScope string

const (
	// UniquePeriod is the scope of UniqueFor.
	UniquePeriod UniqueScope = "period"
	// UniqueQueued is the scope of UniqueWhileQueued and Debounce.
	UniqueQueued UniqueScope = "queued"
	// UniqueUnfinished is the scope of UniqueWhileUnfinished.
	UniqueUnfinished UniqueScope = "unfinished"
)

// Dependency is a job another waits for: to complete if Required, as DependsOn asks, or
// only to finish, as AfterFinished does.
type Dependency struct {
	ID       uuid.UUID
	Required bool
}

// DependsOn makes the job wait, in StatePending, until each of the jobs with the ids has
// completed. Its run time still counts from the send: a job sent with After(time.Hour) runs
// an hour after it was sent or once released, whichever is later. If one of them fails for
// good or is cancelled instead, the job is cancelled, and so are the jobs that depend on it.
// Retrying a failed job does not bring back the jobs it cancelled.
//
// Each id must be of a job that exists, or of one sent earlier or later in the same
// SendMany; a job deleted by its queue's Retention no longer exists. Sending fails with
// ErrJobNotFound otherwise. A job that depends on others cannot hold a dedupe key.
//
// Sending locks the jobs depended on against settling until the send commits, so in a
// transaction of your own (droverpg.Client.With) commit soon after: a worker settling one of them,
// or extending its lease, waits for you.
//
// Depending on many jobs gives fan-in: send the parts, then a job that depends on them all.
func DependsOn(ids ...uuid.UUID) SendOption {
	return depend(ids, true)
}

// AfterFinished makes the job wait, in StatePending, until each of the jobs with the ids
// has finished, however it ended: the job to send when a batch is done, whether or not all
// of it succeeded. Otherwise it is like DependsOn.
func AfterFinished(ids ...uuid.UUID) SendOption {
	return depend(ids, false)
}

func depend(ids []uuid.UUID, required bool) SendOption {
	return func(o *SendOptions) {
		for _, id := range ids {
			o.Dependencies = append(o.Dependencies, Dependency{id, required})
		}
	}
}

// Group puts the job in a group, such as the tenant or account it works for, so that the
// queue's QueueConfig.MaxRunningPerGroup bounds how many of the group's jobs run at once
// across every worker. With a limit of 1 the group's jobs run one at a time, starting in
// the order the queue serves them. A group is not a dedupe key, and the two can be given
// together. It is kept through the job's retries and on its copy in a dead-letter queue, a
// Debounce replaces it with its own, and it means nothing in a queue without the limit. A
// group is 1 to 128 bytes of UTF-8 text; the last Group given wins.
func Group(name string) SendOption {
	return func(o *SendOptions) { o.Group = &name }
}

// ID gives the job an id chosen up front, so the sender can record it first. Sending a job
// whose id exists already is a duplicate. By default each job gets a new UUIDv7.
func ID(id uuid.UUID) SendOption { return func(o *SendOptions) { o.ID = id } }

// At makes the job ready at t.
func At(t time.Time) SendOption {
	return func(o *SendOptions) { o.RunAt = &t }
}

// After makes the job ready d from now, by the database's clock.
func After(d time.Duration) SendOption {
	return func(o *SendOptions) { o.Delay, o.RunAt = d, nil }
}

// Priority orders ready jobs: higher runs first. Default 0.
func Priority(p int) SendOption { return func(o *SendOptions) { o.Priority = p } }

// MaxAttempts overrides the queue's MaxAttempts for this job.
func MaxAttempts(n int) SendOption { return func(o *SendOptions) { o.MaxAttempts = n } }

// UniqueFor makes the job a duplicate of any job sent with the key in the same period,
// counted in fixed slots from the Unix epoch, unless that job was cancelled. The key holds
// while that job is kept, so the queue's Retention should be longer than period.
func UniqueFor(key string, period time.Duration) SendOption {
	return unique(key, UniquePeriod, period, false)
}

// UniqueWhileQueued makes the job a duplicate of a job with the key that no worker has
// claimed yet.
func UniqueWhileQueued(key string) SendOption {
	return unique(key, UniqueQueued, 0, false)
}

// UniqueWhileUnfinished makes the job a duplicate of a job with the key that has not
// finished.
func UniqueWhileUnfinished(key string) SendOption {
	return unique(key, UniqueUnfinished, 0, false)
}

// Debounce replaces the payload, priority, run time and group of the job with the key that no
// worker has claimed yet, or sends a new one. Combined with After, the newest payload runs
// once the sends stop for that long.
func Debounce(key string) SendOption {
	return unique(key, UniqueQueued, 0, true)
}

func unique(key string, scope UniqueScope, period time.Duration, debounce bool) SendOption {
	return func(o *SendOptions) {
		o.Unique, o.Debounce = &Unique{Key: key, Scope: scope, Period: period}, debounce
	}
}

// Sent is the outcome of sending one job.
type Sent struct {
	// ID is the job's id. For a duplicate it is the id of the job in the same queue that
	// took its place: the one with the id sent, the one holding its key, or the waiting job
	// a debounce replaced. It is the zero UUID if that job is gone, or finished and no longer
	// holds the key, by the time drover looks, or if the lookup failed after the send
	// committed.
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
