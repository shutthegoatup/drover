// Package pgdb runs drover's statements on a caller's connection: written for its schema,
// and joining a transaction the caller began rather than ending it.
package pgdb

import (
	"context"
	"regexp"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/drover/internal/invalid"
)

// DefaultSchema is the schema of a config that names none.
const DefaultSchema = "drover"

// DB is what statements run on; see droverpg.DB.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Conn is a DB whose statements are written for a schema.
type Conn struct {
	DB  DB
	SQL *SchemaSQL
}

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// CheckSchema refuses a schema whose name is not a lower-case SQL identifier.
func CheckSchema(schema string) error {
	if !identifier.MatchString(schema) || len(schema) > 63 {
		return invalid.Errorf("drover: schema %q is not a lower-case SQL identifier", schema)
	}
	return nil
}

// InTx runs fn in a transaction, or in a savepoint when the client is bound to one: a
// pgx.Tx, or a connection on which the caller sent BEGIN, where a BEGIN of its own would
// only warn and its COMMIT or ROLLBACK would end the caller's transaction.
func (c Conn) InTx(ctx context.Context, fn func(Conn) error) error {
	if !c.handBegun() {
		return pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
			return fn(Conn{DB: tx, SQL: c.SQL})
		})
	}
	if _, err := c.DB.Exec(ctx, "SAVEPOINT drover_tx"); err != nil {
		return err
	}
	if err := fn(c); err != nil {
		_, _ = c.DB.Exec(context.WithoutCancel(ctx), "ROLLBACK TO SAVEPOINT drover_tx; RELEASE SAVEPOINT drover_tx")
		return err
	}
	_, err := c.DB.Exec(ctx, "RELEASE SAVEPOINT drover_tx")
	return err
}

// InCallersTx reports whether the statements run in a transaction the caller
// began.
func (c Conn) InCallersTx() bool {
	_, isTx := c.DB.(pgx.Tx)
	return isTx || c.handBegun()
}

// handBegun reports whether the client is bound to a connection, not a pgx.Tx, that is in
// a transaction: one the caller began by sending BEGIN.
func (c Conn) handBegun() bool {
	var conn *pgconn.PgConn
	switch db := c.DB.(type) {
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

// SchemaSQL rewrites the schema marker in sqlc's queries, once per query.
type SchemaSQL struct {
	prefix string
	cache  sync.Map
}

const schemaMarker = "/* TEMPLATE: schema */"

// NewSchemaSQL returns the SchemaSQL for a checked schema name.
func NewSchemaSQL(schema string) *SchemaSQL {
	return &SchemaSQL{prefix: pgx.Identifier{schema}.Sanitize() + "."}
}

// Rewrite writes query for the schema.
func (s *SchemaSQL) Rewrite(query string) string {
	if done, ok := s.cache.Load(query); ok {
		return done.(string)
	}
	done := strings.ReplaceAll(query, schemaMarker, s.prefix)
	s.cache.Store(query, done)
	return done
}

func (c Conn) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	return c.DB.Exec(ctx, c.SQL.Rewrite(query), args...)
}

func (c Conn) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return c.DB.Query(ctx, c.SQL.Rewrite(query), args...)
}

func (c Conn) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return c.DB.QueryRow(ctx, c.SQL.Rewrite(query), args...)
}
