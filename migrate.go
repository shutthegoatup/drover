package drover

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type migration struct {
	version int
	sql     string
}

// migrations returns the embedded migrations in order. Each file is named NNN_name.sql.
func migrations() ([]migration, error) {
	names, err := fs.Glob(migrationFiles, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	all := make([]migration, 0, len(names))
	for i, name := range names {
		prefix, _, _ := strings.Cut(strings.TrimPrefix(name, "migrations/"), "_")
		version, err := strconv.Atoi(prefix)
		if err != nil || version != i+1 {
			return nil, fmt.Errorf("drover: migration %s is out of sequence", name)
		}
		body, err := migrationFiles.ReadFile(name)
		if err != nil {
			return nil, err
		}
		all = append(all, migration{version: version, sql: string(body)})
	}
	return all, nil
}

// Migrate creates or upgrades drover's schema. Racing calls are safe: one migrates and the
// rest find the work done. It returns ErrSchemaVersion if the schema is newer than this
// version of drover knows.
func (c *Client) Migrate(ctx context.Context) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	schema := pgx.Identifier{c.schema}.Sanitize()
	return c.inTx(ctx, func(tx templated) error {
		if _, err := tx.db.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "drover.migrate."+c.schema); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, "CREATE TABLE IF NOT EXISTS "+schema+
			".migration (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"); err != nil {
			return err
		}
		var current int
		if err := tx.db.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM "+schema+".migration").Scan(&current); err != nil {
			return err
		}
		if current > len(all) {
			return fmt.Errorf("%w: schema %q is at version %d, this drover knows %d", ErrSchemaVersion, c.schema, current, len(all))
		}
		for _, m := range all[current:] {
			if _, err := tx.db.Exec(ctx, c.sql.rewrite(m.sql)); err != nil {
				return fmt.Errorf("drover: migration %d: %w", m.version, err)
			}
			if _, err := tx.db.Exec(ctx, "INSERT INTO "+schema+".migration (version) VALUES ($1)", m.version); err != nil {
				return err
			}
		}
		return nil
	})
}
