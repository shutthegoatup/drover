package drover

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/drover/internal/dbsqlc"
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

	// Now replaces the database's clock, for tests. Nil uses the database's clock, which
	// every statement reads, so hosts with skewed clocks agree.
	Now func() time.Time
}

// Client sends, leases and manages jobs in one schema.
type Client struct {
	db           DB
	queries      *dbsqlc.Queries
	schema       string
	sql          *schemaSQL
	logger       *slog.Logger
	defaults     QueueConfig
	depthCap     int
	bulkPage     int
	fetchRetries int
	retryWait    func(retry int) time.Duration
	trace        func(context.Context) json.RawMessage
	now          func() time.Time
	// groupTurns holds, by queue, the group a fetch from a queue with MaxRunningPerGroup
	// took its last job from, for the next fetch to start after.
	groupTurns *sync.Map
}

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

const defaultSchema = "drover"

func checkSchema(schema string) error {
	if !identifier.MatchString(schema) || len(schema) > 63 {
		return invalidf("drover: schema %q is not a lower-case SQL identifier", schema)
	}
	return nil
}

// New returns a Client that runs its statements on db, usually a *pgxpool.Pool.
func New(db DB, cfg Config) (*Client, error) {
	if db == nil {
		return nil, errors.New("drover: nil DB")
	}
	if cfg.Schema == "" {
		cfg.Schema = defaultSchema
	}
	if err := checkSchema(cfg.Schema); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.DepthCap == 0 {
		cfg.DepthCap = 10_000
	}
	if cfg.DepthCap < 0 || cfg.DepthCap > math.MaxInt32 {
		return nil, invalidf("drover: DepthCap %d is out of range", cfg.DepthCap)
	}
	if cfg.FetchRetries == 0 {
		cfg.FetchRetries = 10
	}
	defaults, err := cfg.QueueDefaults.resolve(builtinQueueDefaults)
	if err != nil {
		return nil, invalidf("drover: QueueDefaults: %w", err)
	}
	return &Client{
		db:           db,
		queries:      dbsqlc.New(),
		schema:       cfg.Schema,
		sql:          newSchemaSQL(cfg.Schema),
		logger:       cfg.Logger,
		defaults:     defaults,
		depthCap:     cfg.DepthCap,
		bulkPage:     1000,
		fetchRetries: max(cfg.FetchRetries, 0),
		retryWait:    raceRetryWait,
		trace:        cfg.Trace,
		now:          cfg.Now,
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

func (c *Client) conn() templated { return templated{db: c.db, sql: c.sql} }

// clock returns the time to pass to statements: nil means the database's own.
func (c *Client) clock() *time.Time {
	if c.now == nil {
		return nil
	}
	t := c.now()
	return &t
}

// inTx runs fn in a transaction, or in a savepoint when the client is bound to one: a
// pgx.Tx, or a connection on which the caller sent BEGIN, where a BEGIN of its own would
// only warn and its COMMIT or ROLLBACK would end the caller's transaction.
func (c *Client) inTx(ctx context.Context, fn func(templated) error) error {
	if !c.handBegun() {
		return pgx.BeginFunc(ctx, c.db, func(tx pgx.Tx) error {
			return fn(templated{db: tx, sql: c.sql})
		})
	}
	if _, err := c.db.Exec(ctx, "SAVEPOINT drover_tx"); err != nil {
		return err
	}
	if err := fn(templated{db: c.db, sql: c.sql}); err != nil {
		_, _ = c.db.Exec(context.WithoutCancel(ctx), "ROLLBACK TO SAVEPOINT drover_tx; RELEASE SAVEPOINT drover_tx")
		return err
	}
	_, err := c.db.Exec(ctx, "RELEASE SAVEPOINT drover_tx")
	return err
}

// inCallersTx reports whether the client's statements run in a transaction the caller
// began.
func (c *Client) inCallersTx() bool {
	_, isTx := c.db.(pgx.Tx)
	return isTx || c.handBegun()
}

// handBegun reports whether the client is bound to a connection, not a pgx.Tx, that is in
// a transaction: one the caller began by sending BEGIN.
func (c *Client) handBegun() bool {
	var conn *pgconn.PgConn
	switch db := c.db.(type) {
	case pgx.Tx:
		return false
	case interface{ PgConn() *pgconn.PgConn }:
		conn = db.PgConn()
	case interface{ Conn() *pgx.Conn }:
		conn = db.Conn().PgConn()
	default:
		return false
	}
	return conn.TxStatus() != 'I'
}

// schemaSQL rewrites the schema marker in sqlc's queries, once per query.
type schemaSQL struct {
	prefix string
	cache  sync.Map
}

const schemaMarker = "/* TEMPLATE: schema */"

func newSchemaSQL(schema string) *schemaSQL {
	return &schemaSQL{prefix: pgx.Identifier{schema}.Sanitize() + "."}
}

func (s *schemaSQL) rewrite(query string) string {
	if done, ok := s.cache.Load(query); ok {
		return done.(string)
	}
	done := strings.ReplaceAll(query, schemaMarker, s.prefix)
	s.cache.Store(query, done)
	return done
}

// templated is a dbsqlc.DBTX that rewrites the schema marker before each statement.
type templated struct {
	db  DB
	sql *schemaSQL
}

func (t templated) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	return t.db.Exec(ctx, t.sql.rewrite(query), args...)
}

func (t templated) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return t.db.Query(ctx, t.sql.rewrite(query), args...)
}

func (t templated) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return t.db.QueryRow(ctx, t.sql.rewrite(query), args...)
}
