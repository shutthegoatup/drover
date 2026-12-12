package drover

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// requiresMarker opens an up migration that drovers which do not know version N cannot run
// against, as "-- drover:requires N". Without it every drover that ran against the schema
// before the step can run against it after.
const requiresMarker = "-- drover:requires "

type migration struct {
	version  int
	name     string
	up, down string
	requires int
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
		requires, err := parseRequires(string(up), version)
		if err != nil {
			return nil, fmt.Errorf("drover: migration %s: %w", name, err)
		}
		all = append(all, migration{version: version, name: label, up: string(up), down: string(down), requires: requires})
	}
	return all, nil
}

func parseRequires(up string, version int) (int, error) {
	// The release scripts read the marker too, from the very start of the file.
	first, _, _ := strings.Cut(up, "\n")
	first = strings.TrimRight(first, "\r")
	arg, ok := strings.CutPrefix(first, requiresMarker)
	if !ok {
		if strings.Contains(first, strings.TrimSpace(requiresMarker)) {
			return 0, fmt.Errorf("malformed %q", first)
		}
		return 0, nil
	}
	n, err := strconv.Atoi(arg)
	if strings.Trim(arg, "0123456789") != "" || err != nil || n < 1 || n > version {
		return 0, fmt.Errorf("%q must name a version from 1 to %d", first, version)
	}
	return n, nil
}

func createSchema(schema string) string { return "CREATE SCHEMA IF NOT EXISTS " + schema }

func createMigrationTable(schema string) string {
	return "CREATE TABLE IF NOT EXISTS " + schema +
		".migration (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
}

// recordVersion records m as applied. The versions before the requires column exists cannot
// name it, and none of them needs to.
func recordVersion(schema string, m migration) string {
	if m.requires > 0 {
		return fmt.Sprintf("INSERT INTO %s.migration (version, requires) VALUES (%d, %d)", schema, m.version, m.requires)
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
	// Requires, if not 0, is the oldest version a drover must know to run against the
	// schema once this step is applied: older drovers refuse it.
	Requires int
}

// Migrations returns the steps Migrate applies to an empty database, for a host that runs
// its DDL through its own tooling. Run each in its own transaction, in order; Migrate then
// finds the work done.
func (c *Client) Migrations() ([]Migration, error) {
	return migrationSteps(c.schema, c.sql)
}

func migrationSteps(schemaName string, sql *schemaSQL) ([]Migration, error) {
	all, err := migrations()
	if err != nil {
		return nil, err
	}
	schema := pgx.Identifier{schemaName}.Sanitize()
	out := make([]Migration, len(all))
	// Migrate's lock, so that Migrate waits for a step run by other tooling.
	lock := fmt.Sprintf("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0));\n\n", quoteLiteral(migrateLock(schemaName)))
	for i, m := range all {
		var up strings.Builder
		up.WriteString(lock)
		if i == 0 {
			fmt.Fprintf(&up, "%s;\n\n%s;\n\n", createSchema(schema), createMigrationTable(schema))
		}
		fmt.Fprintf(&up, "%s\n\n%s;\n", strings.TrimSpace(sql.rewrite(m.up)), recordVersion(schema, m))
		down := fmt.Sprintf("%s%s\n\n%s;\n", lock, strings.TrimSpace(sql.rewrite(m.down)), forgetVersion(schema, m))
		out[i] = Migration{Version: m.version, Name: m.name, SQL: up.String(), Down: down, Requires: m.requires}
	}
	return out, nil
}

// errMigrateInTx refuses to migrate on a client bound to a transaction: every step must
// commit before the next, which may use what it added. A pgx.Tx and a connection on which
// BEGIN was run by hand are recognised; a wrapper around either is not.
var errMigrateInTx = errors.New("drover: Migrate and MigrateTo commit each step, so they cannot run on a client bound to a transaction")

// Migrate creates or upgrades drover's schema. Racing calls are safe: one migrates and the
// rest find the work done.
//
// A schema that a newer drover has migrated further is left as it is, and this drover runs
// against it, unless a step it does not know requires a newer drover: then Migrate returns
// ErrSchemaVersion. So during a rolling deploy the old version keeps working beside the new
// one, and a drover that falls too far behind stops instead of failing as it runs.
//
// Each step commits on its own, so Migrate cannot run on a client bound to a transaction.
func (c *Client) Migrate(ctx context.Context) error {
	return c.migrate(ctx, -1)
}

// MigrateTo upgrades or downgrades drover's schema to version, where 0 removes drover's
// tables and the versions are those of Migrations. It returns ErrSchemaVersion if the
// schema is at a version this drover does not know, and an error if another process moves
// the schema away from version meanwhile. Like Migrate, it cannot run on a client bound to
// a transaction.
func (c *Client) MigrateTo(ctx context.Context, version int) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	if version < 0 || version > len(all) {
		return invalidf("drover: no schema version %d: this drover knows 0 to %d", version, len(all))
	}
	return c.migrate(ctx, version)
}

// migrate moves the schema one step at a time towards target, or the latest version this
// drover knows if target is negative.
func (c *Client) migrate(ctx context.Context, target int) error {
	if c.inCallersTx() {
		return errMigrateInTx
	}
	all, err := migrations()
	if err != nil {
		return err
	}
	away := -1
	for {
		current, done, err := c.migrateStep(ctx, all, target)
		if err != nil || done {
			return err
		}
		// Racing a call with another target would otherwise undo each other's steps forever.
		distance := abs(current - target)
		if target >= 0 && away >= 0 && distance >= away {
			return fmt.Errorf("drover: another process moved the schema to version %d while migrating to %d", current, target)
		}
		away = distance
	}
}

// migrateStep takes one step towards target in a transaction of its own, and reports the
// version it found. A step can use what an earlier one added only once that has committed,
// as with a new enum value.
func (c *Client) migrateStep(ctx context.Context, all []migration, target int) (current int, done bool, err error) {
	schema := pgx.Identifier{c.schema}.Sanitize()
	err = c.inTx(ctx, func(tx templated) error {
		if _, err := tx.db.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", migrateLock(c.schema)); err != nil {
			return fmt.Errorf("drover: migrate: %w", err)
		}
		if _, err := tx.db.Exec(ctx, createSchema(schema)); err != nil {
			return fmt.Errorf("drover: migrate: %w", err)
		}
		if _, err := tx.db.Exec(ctx, createMigrationTable(schema)); err != nil {
			return fmt.Errorf("drover: migrate: %w", err)
		}
		if err := tx.db.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM "+schema+".migration").Scan(&current); err != nil {
			return fmt.Errorf("drover: migrate: %w", err)
		}
		if current > len(all) {
			return c.newerSchema(ctx, tx, schema, current, len(all), target, &done)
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
			if _, err := tx.db.Exec(ctx, recordVersion(schema, m)); err != nil {
				return fmt.Errorf("drover: migration %d: %w", m.version, err)
			}
		default:
			m := all[current-1]
			if _, err := tx.db.Exec(ctx, c.sql.rewrite(m.down)); err != nil {
				return fmt.Errorf("drover: migration %d down: %w", m.version, err)
			}
			if _, err := tx.db.Exec(ctx, forgetVersion(schema, m)); err != nil {
				return fmt.Errorf("drover: migration %d down: %w", m.version, err)
			}
		}
		return nil
	})
	return current, done, err
}

// newerSchema decides whether this drover, knowing versions up to known, runs against a
// schema a newer drover migrated to current.
func (c *Client) newerSchema(ctx context.Context, tx templated, schema string, current, known, target int, done *bool) error {
	var requires int
	if err := tx.db.QueryRow(ctx, "SELECT coalesce(max(requires), 0) FROM "+schema+".migration").Scan(&requires); err != nil {
		return fmt.Errorf("drover: migrate: %w", err)
	}
	if target >= 0 || requires > known {
		// MigrateTo must know the current version to step down from it; Migrate only what it requires.
		need := requires
		if target >= 0 {
			need = current
		}
		return fmt.Errorf("%w: schema %q is at version %d and needs a drover that knows version %d; this one knows %d",
			ErrSchemaVersion, c.schema, current, need, known)
	}
	c.logger.InfoContext(ctx, "drover: running against a schema a newer drover migrated",
		"schema", c.schema, "version", current, "known", known)
	*done = true
	return nil
}

func migrateLock(schema string) string { return "drover.migrate." + schema }

// quoteLiteral quotes s, a checked schema name with no quotes in it, as an SQL string.
func quoteLiteral(s string) string { return "'" + s + "'" }

// CheckSchema reports whether this drover can run against the schema as it is, without
// changing it: for a host that applies drover's migrations with its own tooling and so does
// not call Migrate. It returns ErrSchemaBehind if a step this drover needs has not been
// applied, and ErrSchemaVersion if the schema is newer and requires a newer drover.
func (c *Client) CheckSchema(ctx context.Context) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	schema := pgx.Identifier{c.schema}.Sanitize()
	var current, requires int
	// Probing with to_regclass, not by querying a missing table, keeps a caller's transaction alive.
	var exists bool
	if err := c.db.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", schema+".migration").Scan(&exists); err != nil {
		return fmt.Errorf("drover: check schema: %w", err)
	}
	if exists {
		if err := c.db.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM "+schema+".migration").Scan(&current); err != nil {
			return fmt.Errorf("drover: check schema: %w", err)
		}
	}
	if current < len(all) {
		return fmt.Errorf("%w: schema %q is at version %d; this drover needs %d", ErrSchemaBehind, c.schema, current, len(all))
	}
	if err := c.db.QueryRow(ctx, "SELECT coalesce(max(requires), 0) FROM "+schema+".migration").Scan(&requires); err != nil {
		return fmt.Errorf("drover: check schema: %w", err)
	}
	if requires > len(all) {
		return fmt.Errorf("%w: schema %q is at version %d and needs a drover that knows version %d; this one knows %d",
			ErrSchemaVersion, c.schema, current, requires, len(all))
	}
	return nil
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
