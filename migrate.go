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

// breakingMarker opens an up migration that the drover before it cannot run against.
const breakingMarker = "-- drover:breaking"

type migration struct {
	version  int
	name     string
	up, down string
	breaking bool
}

// migrations returns the embedded migrations in order. Each is a pair of files,
// NNN_name.up.sql and NNN_name.down.sql.
func migrations() ([]migration, error) {
	names, err := fs.Glob(migrationFiles, "migrations/*.up.sql")
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	all := make([]migration, 0, len(names))
	for i, name := range names {
		base := strings.TrimSuffix(strings.TrimPrefix(name, "migrations/"), ".up.sql")
		prefix, label, _ := strings.Cut(base, "_")
		version, err := strconv.Atoi(prefix)
		if err != nil || version != i+1 {
			return nil, fmt.Errorf("drover: migration %s is out of sequence", name)
		}
		up, err := migrationFiles.ReadFile(name)
		if err != nil {
			return nil, err
		}
		down, err := migrationFiles.ReadFile("migrations/" + base + ".down.sql")
		if err != nil {
			return nil, fmt.Errorf("drover: migration %s has no down migration: %w", name, err)
		}
		all = append(all, migration{
			version:  version,
			name:     label,
			up:       string(up),
			down:     string(down),
			breaking: strings.HasPrefix(string(up), breakingMarker),
		})
	}
	return all, nil
}

func createSchema(schema string) string { return "CREATE SCHEMA IF NOT EXISTS " + schema }

func createMigrationTable(schema string) string {
	return "CREATE TABLE IF NOT EXISTS " + schema +
		".migration (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
}

// recordVersion records m as applied. Versions before the breaking column exists cannot
// name it, and none of them is breaking.
func recordVersion(schema string, m migration) string {
	if m.breaking {
		return fmt.Sprintf("INSERT INTO %s.migration (version, breaking) VALUES (%d, true)", schema, m.version)
	}
	return fmt.Sprintf("INSERT INTO %s.migration (version) VALUES (%d)", schema, m.version)
}

func forgetVersion(schema string, m migration) string {
	return fmt.Sprintf("DELETE FROM %s.migration WHERE version = %d", schema, m.version)
}

// Migration is one step of drover's schema, written for the client's schema.
type Migration struct {
	Version int
	Name    string
	// SQL applies the step and records its version. The first step also creates the schema
	// and the table the versions are recorded in.
	SQL string
	// Down reverts the step and forgets its version. A step that adds an enum value leaves
	// it in place, since Postgres cannot drop one; applying the step again is then harmless.
	Down string
	// Breaking reports a step that the drover before it cannot run against.
	Breaking bool
}

// Migrations returns the steps Migrate applies to an empty database, for a host that runs
// its DDL through its own tooling. Run each in its own transaction, in order; Migrate then
// finds the work done.
func (c *Client) Migrations() ([]Migration, error) {
	all, err := migrations()
	if err != nil {
		return nil, err
	}
	schema := pgx.Identifier{c.schema}.Sanitize()
	out := make([]Migration, len(all))
	for i, m := range all {
		var up strings.Builder
		if i == 0 {
			fmt.Fprintf(&up, "%s;\n\n%s;\n\n", createSchema(schema), createMigrationTable(schema))
		}
		fmt.Fprintf(&up, "%s\n\n%s;\n", strings.TrimSpace(c.sql.rewrite(m.up)), recordVersion(schema, m))
		down := fmt.Sprintf("%s\n\n%s;\n", strings.TrimSpace(c.sql.rewrite(m.down)), forgetVersion(schema, m))
		out[i] = Migration{Version: m.version, Name: m.name, SQL: up.String(), Down: down, Breaking: m.breaking}
	}
	return out, nil
}

// Migrate creates or upgrades drover's schema. Racing calls are safe: one migrates and the
// rest find the work done.
//
// A schema that a newer drover has migrated further is left as it is, and this drover runs
// against it, unless one of the steps it does not know is breaking: then Migrate returns
// ErrSchemaVersion. So during a rolling deploy the old version keeps working beside the
// new one.
//
// Each step commits on its own, so Migrate must not be called on a client bound to a
// transaction.
func (c *Client) Migrate(ctx context.Context) error {
	return c.migrate(ctx, -1)
}

// MigrateTo upgrades or downgrades drover's schema to version, where 0 removes drover's
// tables and the versions are those of Migrations. It returns ErrSchemaVersion if the
// schema is at a version this drover does not know. Like Migrate, it must not be called on
// a client bound to a transaction.
func (c *Client) MigrateTo(ctx context.Context, version int) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	if version < 0 || version > len(all) {
		return fmt.Errorf("drover: no schema version %d: this drover knows 1 to %d", version, len(all))
	}
	return c.migrate(ctx, version)
}

// migrate moves the schema one step at a time towards target, or the latest version this
// drover knows if target is negative.
func (c *Client) migrate(ctx context.Context, target int) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	for {
		done, err := c.migrateStep(ctx, all, target)
		if err != nil || done {
			return err
		}
	}
}

// migrateStep takes one step towards target in a transaction of its own: a step can use
// what an earlier one added only once that has committed, as with a new enum value.
func (c *Client) migrateStep(ctx context.Context, all []migration, target int) (done bool, err error) {
	schema := pgx.Identifier{c.schema}.Sanitize()
	err = c.inTx(ctx, func(tx templated) error {
		if _, err := tx.db.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "drover.migrate."+c.schema); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, createSchema(schema)); err != nil {
			return err
		}
		if _, err := tx.db.Exec(ctx, createMigrationTable(schema)); err != nil {
			return err
		}
		var current int
		if err := tx.db.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM "+schema+".migration").Scan(&current); err != nil {
			return err
		}
		if current > len(all) {
			var breaking int
			q := "SELECT coalesce(max(version) FILTER (WHERE breaking), 0) FROM " + schema + ".migration"
			if err := tx.db.QueryRow(ctx, q).Scan(&breaking); err != nil {
				return err
			}
			if target >= 0 || breaking > len(all) {
				return fmt.Errorf("%w: schema %q is at version %d, this drover knows %d", ErrSchemaVersion, c.schema, current, len(all))
			}
			c.logger.InfoContext(ctx, "drover: running against a schema a newer drover migrated",
				"schema", c.schema, "version", current, "known", len(all))
			done = true
			return nil
		}
		want := target
		if want < 0 {
			want = len(all)
		}
		switch {
		case current == want:
			done = true
			return nil
		case current < want:
			m := all[current]
			if _, err := tx.db.Exec(ctx, c.sql.rewrite(m.up)); err != nil {
				return fmt.Errorf("drover: migration %d: %w", m.version, err)
			}
			_, err := tx.db.Exec(ctx, recordVersion(schema, m))
			return err
		default:
			m := all[current-1]
			if _, err := tx.db.Exec(ctx, c.sql.rewrite(m.down)); err != nil {
				return fmt.Errorf("drover: migration %d down: %w", m.version, err)
			}
			_, err := tx.db.Exec(ctx, forgetVersion(schema, m))
			return err
		}
	})
	return done, err
}
