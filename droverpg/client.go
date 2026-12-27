// Package droverpg keeps drover's queues in Postgres: it sends jobs and leases them to
// workers, manages jobs, queues and schedules, and supervises them.
//
// A [Client] sends jobs, inside the caller's transaction if it is given one with
// [Client.With], and is the drover.Transport of workers with a database connection. The
// schema it needs is made by package drovermigrate.
//
// A [Supervisor] must run somewhere against the same schema. It makes deferred and
// retrying jobs ready, fails attempts whose lease ran out, fires schedules and deletes
// finished jobs past their queue's retention. A drover.Worker on a Client runs one unless
// its config says NoSupervisor; supervisors on one schema share the work safely.
//
// Every statement's cost depends on the rows it touches, not on the size of the job table.
package droverpg

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/drover/internal/dbsqlc"
	"github.com/shutthegoatup/drover/internal/invalid"
	"github.com/shutthegoatup/drover/internal/pgdb"
)

// DB is what a Client runs statements on: a *pgxpool.Pool, a *pgx.Conn, a *pgxpool.Conn or
// a pgx.Tx. A connection on which the caller sent BEGIN works as a pgx.Tx does: drover's
// statements join the caller's transaction, and none of them ends it.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Config configures a Client. The zero value is ready to use.
type Config struct {
	// Schema holds drover's tables. Default "drover". It must be a lower-case SQL identifier.
	Schema string

	// Logger receives drover's logs. Default slog.Default().
	Logger *slog.Logger

	// QueueDefaults fills the settings a queue leaves unset; its own unset fields take
	// drover's defaults (see QueueConfig).
	QueueDefaults QueueConfig

	// DepthCap bounds the counts Depth reports, so that a deep queue costs no more to
	// measure than one at the cap. Default 10,000.
	DepthCap int

	// FetchRetries is how many times Fetch sends its claim again after it failed for racing
	// another transaction: a deadlock, or a serialization failure, as YugabyteDB reports with
	// SQLSTATE 40001 or, at commit, as an internal error. Complete, Fail, Release, Cancel and
	// the insert of Send and SendMany retry as often. Each retry waits a random time first, up
	// to 2ms doubling with each retry to at most 100ms. Nothing in a transaction the caller
	// began is retried. Default 10. Negative: none.
	FetchRetries int

	// Trace returns the trace context to store with each job sent under ctx, for a worker
	// to continue. Default none.
	Trace func(ctx context.Context) json.RawMessage

	// Supervisor configures the Supervisor that Supervise runs, as a drover.Worker on the
	// client does while it works. It logs to the client's Logger unless given its own, not to
	// the worker's.
	Supervisor SupervisorConfig

	// Now replaces the database's clock, for tests. Nil uses the database's clock, which
	// every statement reads, so hosts with skewed clocks agree.
	Now func() time.Time
}

// Client sends, leases and manages jobs in one schema.
type Client struct {
	db           DB
	queries      *dbsqlc.Queries
	schema       string
	sql          *pgdb.SchemaSQL
	logger       *slog.Logger
	defaults     QueueConfig
	depthCap     int
	bulkPage     int
	fetchRetries int
	retryWait    func(retry int) time.Duration
	trace        func(context.Context) json.RawMessage
	now          func() time.Time
	supervisor   SupervisorConfig
	// groupTurns holds, by queue, the group a fetch from a queue with MaxRunningPerGroup
	// took its last job from, for the next fetch to start after.
	groupTurns *sync.Map
}

// New returns a Client that runs its statements on db, usually a *pgxpool.Pool.
func New(db DB, cfg Config) (*Client, error) {
	if db == nil {
		return nil, errors.New("drover: nil DB")
	}
	if cfg.Schema == "" {
		cfg.Schema = pgdb.DefaultSchema
	}
	if err := pgdb.CheckSchema(cfg.Schema); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.DepthCap == 0 {
		cfg.DepthCap = 10_000
	}
	if cfg.DepthCap < 0 || cfg.DepthCap > math.MaxInt32 {
		return nil, invalid.Errorf("drover: DepthCap %d is out of range", cfg.DepthCap)
	}
	if cfg.FetchRetries == 0 {
		cfg.FetchRetries = 10
	}
	defaults, err := cfg.QueueDefaults.resolve(builtinQueueDefaults)
	if err != nil {
		return nil, invalid.Errorf("drover: QueueDefaults: %w", err)
	}
	return &Client{
		db:           db,
		queries:      dbsqlc.New(),
		schema:       cfg.Schema,
		sql:          pgdb.NewSchemaSQL(cfg.Schema),
		logger:       cfg.Logger,
		defaults:     defaults,
		depthCap:     cfg.DepthCap,
		bulkPage:     1000,
		fetchRetries: max(cfg.FetchRetries, 0),
		retryWait:    raceRetryWait,
		trace:        cfg.Trace,
		now:          cfg.Now,
		supervisor:   cfg.Supervisor,
		groupTurns:   &sync.Map{},
	}, nil
}

// With returns a Client that runs its statements on db, typically the caller's
// transaction: a job sent, or a lease settled, through it takes effect only if that
// transaction commits.
func (c *Client) With(db DB) *Client {
	bound := *c
	bound.db = db
	return &bound
}

// Schema returns the schema the client's tables are in.
func (c *Client) Schema() string { return c.schema }

func (c *Client) conn() pgdb.Conn { return pgdb.Conn{DB: c.db, SQL: c.sql} }

// clock returns the time to pass to statements: nil means the database's own.
func (c *Client) clock() *time.Time {
	if c.now == nil {
		return nil
	}
	t := c.now()
	return &t
}
