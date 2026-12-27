package droverpg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// SQLTx returns a DB that runs drover's statements in tx, a database/sql transaction on
// pgx's stdlib driver (github.com/jackc/pgx/v5/stdlib), as an ORM such as gorm opens one.
// Pass it to Client.With, so that a job sent or a lease settled takes effect only if tx
// commits:
//
//	_, err := c.With(droverpg.SQLTx(tx)).Send(ctx, "thumbnails", Thumbnail{Photo: 42})
//
// It serves drover's statements only, and is not safe for concurrent use. Prefer a pgx.Tx
// where there is one: values cross database/sql as text and are decoded again.
func SQLTx(tx *sql.Tx) DB {
	return &sqlTx{tx: tx, types: pgtype.NewMap()}
}

// sqlTx is a pgx.Tx over a *sql.Tx, or over a savepoint in one when name is set.
type sqlTx struct {
	tx     *sql.Tx
	types  *pgtype.Map
	name   string
	nested int
	closed bool
}

var errSQLTxUnsupported = errors.New("drover: not supported on a database/sql transaction")

func (t *sqlTx) Begin(ctx context.Context) (pgx.Tx, error) {
	if t.closed {
		return nil, pgx.ErrTxClosed
	}
	t.nested++
	name := "drover_sp_" + strconv.Itoa(t.nested)
	if t.name != "" {
		name = t.name + "_" + strconv.Itoa(t.nested)
	}
	if _, err := t.tx.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return nil, err
	}
	return &sqlTx{tx: t.tx, types: t.types, name: name}, nil
}

func (t *sqlTx) Commit(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	if t.name == "" {
		return t.tx.Commit()
	}
	_, err := t.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+t.name)
	return err
}

func (t *sqlTx) Rollback(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	if t.name == "" {
		return t.tx.Rollback()
	}
	if _, err := t.tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+t.name); err != nil {
		return err
	}
	_, err := t.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+t.name)
	return err
}

func (t *sqlTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errSQLTxUnsupported
}

func (t *sqlTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }

func (t *sqlTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, errSQLTxUnsupported
}

func (t *sqlTx) Conn() *pgx.Conn { return nil }

func (t *sqlTx) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	res, err := t.tx.ExecContext(ctx, query, args...)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	// database/sql keeps only the count; CommandTag.RowsAffected reads it from the tag's end.
	return pgconn.NewCommandTag("EXEC " + strconv.FormatInt(n, 10)), nil
}

func (t *sqlTx) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	rows, err := t.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	cols, err := rows.ColumnTypes()
	if err != nil {
		rows.Close()
		return nil, err
	}
	fields := make([]pgconn.FieldDescription, len(cols))
	for i, col := range cols {
		fields[i] = pgconn.FieldDescription{Name: col.Name(), DataTypeOID: t.oid(col.DatabaseTypeName())}
	}
	return &sqlRows{rows: rows, types: t.types, fields: fields}, nil
}

// oid finds the type that the stdlib driver names, by name or, for a type it does not
// know such as drover's enums, by number. Unknown types are read as text.
func (t *sqlTx) oid(name string) uint32 {
	if typ, ok := t.types.TypeForName(strings.ToLower(name)); ok {
		return typ.OID
	}
	if n, err := strconv.ParseUint(name, 10, 32); err == nil {
		if _, ok := t.types.TypeForOID(uint32(n)); ok {
			return uint32(n)
		}
	}
	return pgtype.TextOID
}

func (t *sqlTx) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	rows, err := t.Query(ctx, query, args...)
	return &sqlRow{rows: rows, err: err}
}

// SendBatch runs the batch's statements one by one. They are in tx already, so they keep
// the one transaction a batch would give them.
func (t *sqlTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return &sqlBatch{ctx: ctx, tx: t, queries: b.QueuedQueries}
}

type sqlRows struct {
	rows   *sql.Rows
	types  *pgtype.Map
	fields []pgconn.FieldDescription
	values []any
	err    error
}

func (r *sqlRows) Close()                                       { r.rows.Close() }
func (r *sqlRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *sqlRows) FieldDescriptions() []pgconn.FieldDescription { return r.fields }
func (r *sqlRows) RawValues() [][]byte                          { return nil }
func (r *sqlRows) Conn() *pgx.Conn                              { return nil }
func (r *sqlRows) TypeMap() *pgtype.Map                         { return r.types }

func (r *sqlRows) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.rows.Err()
}

func (r *sqlRows) Next() bool {
	if r.err != nil || !r.rows.Next() {
		r.rows.Close()
		return false
	}
	if r.values == nil {
		r.values = make([]any, len(r.fields))
	}
	ptrs := make([]any, len(r.values))
	for i := range r.values {
		ptrs[i] = &r.values[i]
	}
	if err := r.rows.Scan(ptrs...); err != nil {
		r.err = err
		r.rows.Close()
		return false
	}
	return true
}

func (r *sqlRows) Values() ([]any, error) { return r.values, nil }

// Scan decodes each value as pgx would: the stdlib driver gives what it cannot represent
// in a driver.Value as text, and anything else is encoded back to its binary form first.
func (r *sqlRows) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return fmt.Errorf("drover: scanning %d values into %d targets", len(r.values), len(dest))
	}
	for i, v := range r.values {
		if dest[i] == nil {
			continue
		}
		oid := r.fields[i].DataTypeOID
		var src []byte
		format := int16(pgtype.TextFormatCode)
		switch v := v.(type) {
		case nil:
		case string:
			src = []byte(v)
		case []byte:
			src = v
		default:
			var err error
			if src, err = r.types.Encode(oid, pgtype.BinaryFormatCode, v, nil); err != nil {
				return fmt.Errorf("drover: column %s: %w", r.fields[i].Name, err)
			}
			format = pgtype.BinaryFormatCode
		}
		if err := r.types.Scan(oid, format, src, dest[i]); err != nil {
			return fmt.Errorf("drover: column %s: %w", r.fields[i].Name, err)
		}
	}
	return nil
}

type sqlRow struct {
	rows pgx.Rows
	err  error
}

func (r *sqlRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return pgx.ErrNoRows
	}
	if err := r.rows.Scan(dest...); err != nil {
		return err
	}
	r.rows.Close()
	return r.rows.Err()
}

type sqlBatch struct {
	ctx     context.Context
	tx      *sqlTx
	queries []*pgx.QueuedQuery
	next    int
	err     error
}

func (b *sqlBatch) pop() (*pgx.QueuedQuery, error) {
	if b.err != nil {
		return nil, b.err
	}
	if b.next == len(b.queries) {
		return nil, errors.New("drover: no more statements in the batch")
	}
	q := b.queries[b.next]
	b.next++
	return q, nil
}

func (b *sqlBatch) Exec() (pgconn.CommandTag, error) {
	q, err := b.pop()
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := b.tx.Exec(b.ctx, q.SQL, q.Arguments...)
	b.err = err
	return tag, err
}

func (b *sqlBatch) Query() (pgx.Rows, error) {
	q, err := b.pop()
	if err != nil {
		return nil, err
	}
	rows, err := b.tx.Query(b.ctx, q.SQL, q.Arguments...)
	b.err = err
	return rows, err
}

func (b *sqlBatch) QueryRow() pgx.Row {
	rows, err := b.Query()
	return &sqlRow{rows: rows, err: err}
}

func (b *sqlBatch) Tx() pgx.Tx { return nil }

func (b *sqlBatch) Close() error {
	for b.err == nil && b.next < len(b.queries) {
		_, _ = b.Exec()
	}
	return b.err
}
