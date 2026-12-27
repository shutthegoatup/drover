package drovermigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover/internal/pgtest"
	"github.com/shutthegoatup/drover/internal/schematest"
)

// newMigrator returns a Migrator for a schema of the test's own, already migrated.
func newMigrator(t *testing.T) *Migrator {
	t.Helper()
	mg, err := New(pgtest.Pool(t), Config{Schema: pgtest.Schema(t), Logger: slog.New(slog.NewTextHandler(t.Output(), nil))})
	if err != nil {
		t.Fatal(err)
	}
	if err := mg.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return mg
}

// on returns a Migrator for mg's schema that runs on db.
func on(t *testing.T, mg *Migrator, db DB) *Migrator {
	t.Helper()
	bound, err := New(db, Config{Schema: mg.schema, Logger: mg.logger})
	if err != nil {
		t.Fatal(err)
	}
	return bound
}

func catalog(t *testing.T, mg *Migrator) string {
	t.Helper()
	got, err := schematest.Catalog(t.Context(), pgtest.Pool(t), mg.schema)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func diffCatalogs(t *testing.T, route string, want, got string) {
	t.Helper()
	if want != got {
		t.Errorf("%s: schema differs from a fresh install:\n%s", route, schematest.Diff(want, got))
	}
}

func knownVersions(t *testing.T) int {
	t.Helper()
	all, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	return len(all)
}

// Every route to the latest version, from every earlier version and back down to it, must
// end in the schema a fresh install has.
func TestMigrationRoutesMatchFreshInstall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fresh := newMigrator(t)
	want := catalog(t, fresh)
	n := knownVersions(t)
	for k := range n {
		t.Run(fmt.Sprintf("up from %d", k), func(t *testing.T) {
			t.Parallel()
			mg := newMigrator(t)
			if err := mg.MigrateTo(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
			if err := mg.MigrateTo(t.Context(), k); err != nil {
				t.Fatal(err)
			}
			if err := mg.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			diffCatalogs(t, fmt.Sprintf("0 → %d → %d", k, n), want, catalog(t, mg))
		})
		t.Run(fmt.Sprintf("down to %d", k), func(t *testing.T) {
			t.Parallel()
			mg := newMigrator(t)
			if err := mg.MigrateTo(t.Context(), k); err != nil {
				t.Fatal(err)
			}
			if err := mg.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			diffCatalogs(t, fmt.Sprintf("%d → %d → %d", n, k, n), want, catalog(t, mg))
		})
	}
}

func TestMigrateToZeroLeavesOnlyVersions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mg := newMigrator(t)
	if err := mg.MigrateTo(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	var objects int
	q := `SELECT count(*) FROM pg_class AS r JOIN pg_namespace AS n ON n.oid = r.relnamespace
	      WHERE n.nspname = $1 AND r.relname NOT IN ('migration', 'migration_pkey')`
	if err := pgtest.Pool(t).QueryRow(ctx, q, mg.schema).Scan(&objects); err != nil {
		t.Fatal(err)
	}
	var types int
	q = `SELECT count(*) FROM pg_type AS t JOIN pg_namespace AS n ON n.oid = t.typnamespace
	     WHERE n.nspname = $1 AND t.typtype = 'e'`
	if err := pgtest.Pool(t).QueryRow(ctx, q, mg.schema).Scan(&types); err != nil {
		t.Fatal(err)
	}
	var versions int
	if err := pgtest.Pool(t).QueryRow(ctx, "SELECT count(*) FROM "+mg.schema+".migration").Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if objects != 0 || types != 0 || versions != 0 {
		t.Fatalf("after MigrateTo(0): %d relations, %d enums, %d versions left", objects, types, versions)
	}
	if err := mg.MigrateTo(ctx, knownVersions(t)+1); err == nil {
		t.Fatal("MigrateTo a version this drover does not know succeeded")
	}
}

// Migrations' SQL, run by hand in order and then its Down in reverse, must make the same
// schema Migrate does and then remove it.
func TestMigrationsByHandMatchMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fresh := newMigrator(t)
	want := catalog(t, fresh)
	mg := newMigrator(t)
	p := pgtest.Pool(t)
	if _, err := p.Exec(ctx, "DROP SCHEMA "+mg.schema+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	steps, err := mg.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range steps {
		if _, err := p.Exec(ctx, m.SQL); err != nil {
			t.Fatalf("migration %d: %v", m.Version, err)
		}
	}
	diffCatalogs(t, "Migrations by hand", want, catalog(t, mg))
	for _, m := range slices.Backward(steps) {
		if _, err := p.Exec(ctx, m.Down); err != nil {
			t.Fatalf("migration %d down: %v", m.Version, err)
		}
	}
	if err := mg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	diffCatalogs(t, "Migrations down by hand, then Migrate", want, catalog(t, mg))
}

func TestParseRequires(t *testing.T) {
	for _, tc := range []struct {
		up      string
		want    int
		wantErr bool
	}{
		{up: "ALTER TABLE x;", want: 0},
		{up: "-- drover:requires 2\nALTER TABLE x;", want: 2},
		{up: "-- drover:requires 3\n", wantErr: true},
		{up: "-- drover:requires 0\n", wantErr: true},
		{up: "-- drover:requires two\n", wantErr: true},
		{up: "-- drover:requiresX 2\n", wantErr: true},
		{up: " -- drover:requires 2\n", wantErr: true},
		{up: "-- drover:requires 2\r\nALTER TABLE x;", want: 2},
		{up: "-- drover:requires +2\n", wantErr: true},
		{up: "-- drover:requires 2 \n", wantErr: true},
	} {
		got, err := parseRequires(tc.up, 2)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("parseRequires(%q) = %d, %v; want %d, error %v", tc.up, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestMigrateRefusesTransaction(t *testing.T) {
	t.Parallel()
	mg := newMigrator(t)
	tx, err := pgtest.Pool(t).Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := on(t, mg, tx).Migrate(t.Context()); !errors.Is(err, errMigrateInTx) {
		t.Fatalf("Migrate in a transaction: err = %v", err)
	}
	if err := on(t, mg, tx).MigrateTo(t.Context(), 1); !errors.Is(err, errMigrateInTx) {
		t.Fatalf("MigrateTo in a transaction: err = %v", err)
	}
	conn, err := pgtest.Pool(t).Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(t.Context(), "BEGIN"); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(context.WithoutCancel(t.Context()), "ROLLBACK")
	if err := on(t, mg, conn).Migrate(t.Context()); !errors.Is(err, errMigrateInTx) {
		t.Fatalf("Migrate on a hand-begun connection: err = %v", err)
	}
}

// A rollback racing a process that migrates up must end, not undo each other's steps.
func TestMigrateToRacingMigrate(t *testing.T) {
	t.Parallel()
	shared := newMigrator(t)
	// The test holds four connections at once; parallel tests could take them from the
	// shared pool, which has only max(4, NumCPU).
	p, err := pgxpool.NewWithConfig(t.Context(), pgtest.Pool(t).Config())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	mg, err := New(p, Config{Schema: shared.schema})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	waiting := func(n int) {
		t.Helper()
		for {
			var got int
			q := `SELECT count(*) FROM pg_locks
			      WHERE locktype = 'advisory' AND NOT granted AND objsubid = 1
			        AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			        AND classid = ((hashtextextended($1, 0) >> 32) & x'ffffffff'::bigint)::oid
			        AND objid = (hashtextextended($1, 0) & x'ffffffff'::bigint)::oid`
			if err := p.QueryRow(ctx, q, "drover.migrate."+mg.schema).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got >= n {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	// Hold the migration lock so that MigrateTo and then Migrate queue behind it, each
	// to be granted the lock in turn after the other's step.
	hold, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.Background()) }()
	if _, err := hold.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "drover.migrate."+mg.schema); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var down error
	wg.Go(func() { down = mg.MigrateTo(ctx, 1) })
	waiting(1)
	wg.Go(func() {
		if err := mg.Migrate(ctx); err != nil {
			t.Error(err)
		}
	})
	waiting(2)
	if err := hold.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if ctx.Err() != nil {
		t.Fatal("MigrateTo and Migrate undid each other's steps until the deadline")
	}
	if down == nil || !strings.Contains(down.Error(), "another process moved the schema") {
		t.Fatalf("MigrateTo racing Migrate: err = %v, want the schema reported moved", down)
	}
}
