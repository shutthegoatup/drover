package drover

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// catalog describes every object in c's schema in a form that does not depend on the
// schema's name or the order the objects were made in, so that two schemas reached by
// different routes can be compared.
func catalog(t *testing.T, c *Client) string {
	t.Helper()
	queries := []string{
		// Every relation: tables, indexes, sequences, views and composite types, with
		// their storage options and comments.
		`SELECT format('relation %s kind=%s options=%s comment=%s', r.relname, r.relkind,
		     coalesce(array_to_string(r.reloptions, ','), '-'), coalesce(obj_description(r.oid, 'pg_class'), '-'))
		 FROM pg_class AS r JOIN pg_namespace AS n ON n.oid = r.relnamespace WHERE n.nspname = $1`,
		// Columns in order, counting only live ones: a dropped column leaves a gap in attnum.
		`SELECT format('column %s.%s #%s %s null=%s default=%s identity=%s generated=%s collation=%s comment=%s',
		     r.relname, a.attname, row_number() OVER (PARTITION BY r.oid ORDER BY a.attnum),
		     format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, coalesce(pg_get_expr(d.adbin, d.adrelid), '-'),
		     a.attidentity, a.attgenerated, coalesce(co.collname, '-'), coalesce(col_description(r.oid, a.attnum), '-'))
		 FROM pg_attribute AS a
		 JOIN pg_class AS r ON r.oid = a.attrelid
		 JOIN pg_namespace AS n ON n.oid = r.relnamespace
		 LEFT JOIN pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		 LEFT JOIN pg_collation AS co ON co.oid = a.attcollation AND a.attcollation <> 100
		 WHERE n.nspname = $1 AND a.attnum > 0 AND NOT a.attisdropped`,
		`SELECT format('index %s %s', i.indexname, i.indexdef) FROM pg_indexes AS i WHERE i.schemaname = $1`,
		// Constraints on tables and on domains.
		`SELECT format('constraint %s.%s %s', coalesce(r.relname, ty.typname), k.conname, pg_get_constraintdef(k.oid))
		 FROM pg_constraint AS k
		 JOIN pg_namespace AS n ON n.oid = k.connamespace
		 LEFT JOIN pg_class AS r ON r.oid = k.conrelid
		 LEFT JOIN pg_type AS ty ON ty.oid = k.contypid
		 WHERE n.nspname = $1`,
		// Enums with their labels in order, domains with their base type, composite types.
		`SELECT format('type %s kind=%s base=%s labels=%s', t.typname, t.typtype,
		     CASE WHEN t.typtype = 'd' THEN format_type(t.typbasetype, t.typtypmod) ELSE '-' END,
		     coalesce((SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) FROM pg_enum AS e WHERE e.enumtypid = t.oid), '-'))
		 FROM pg_type AS t
		 JOIN pg_namespace AS n ON n.oid = t.typnamespace
		 LEFT JOIN pg_class AS r ON r.oid = t.typrelid
		 WHERE n.nspname = $1 AND t.typtype IN ('e', 'd', 'c') AND (t.typrelid = 0 OR r.relkind = 'c')`,
		`SELECT format('function %s', pg_get_functiondef(p.oid))
		 FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = $1`,
		`SELECT format('trigger %s', pg_get_triggerdef(g.oid))
		 FROM pg_trigger AS g JOIN pg_class AS r ON r.oid = g.tgrelid JOIN pg_namespace AS n ON n.oid = r.relnamespace
		 WHERE n.nspname = $1 AND NOT g.tgisinternal`,
		`SELECT format('view %s %s', v.viewname, v.definition) FROM pg_views AS v WHERE v.schemaname = $1`,
		`SELECT format('policy %s.%s %s %s', p.tablename, p.policyname, p.cmd, coalesce(p.qual, '-'))
		 FROM pg_policies AS p WHERE p.schemaname = $1`,
	}
	var lines []string
	for _, q := range queries {
		rows, err := pool(t).Query(t.Context(), q, c.Schema())
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			lines = append(lines, strings.ReplaceAll(line, c.Schema(), "SCHEMA"))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}
	versions, err := pool(t).Query(t.Context(), "SELECT format('version %s requires=%s', version, requires) FROM "+c.Schema()+".migration")
	if err != nil {
		t.Fatal(err)
	}
	for versions.Next() {
		var line string
		if err := versions.Scan(&line); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := versions.Err(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func knownVersions(t *testing.T) int {
	t.Helper()
	all, err := migrations()
	if err != nil {
		t.Fatal(err)
	}
	return len(all)
}

func diffCatalogs(t *testing.T, route string, want, got string) {
	t.Helper()
	if want == got {
		return
	}
	wantSet := map[string]bool{}
	for _, l := range strings.Split(want, "\n") {
		wantSet[l] = true
	}
	gotSet := map[string]bool{}
	for _, l := range strings.Split(got, "\n") {
		gotSet[l] = true
	}
	var diff []string
	for l := range wantSet {
		if !gotSet[l] {
			diff = append(diff, "- "+l)
		}
	}
	for l := range gotSet {
		if !wantSet[l] {
			diff = append(diff, "+ "+l)
		}
	}
	slices.Sort(diff)
	t.Errorf("%s: schema differs from a fresh install:\n%s", route, strings.Join(diff, "\n"))
}

// Every route to the latest version, from every earlier version and back down to it, must
// end in the schema a fresh install has.
func TestMigrationRoutesMatchFreshInstall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fresh, _ := newClient(t, Config{})
	want := catalog(t, fresh)
	n := knownVersions(t)
	for k := range n {
		t.Run(fmt.Sprintf("up from %d", k), func(t *testing.T) {
			t.Parallel()
			c, _ := newClient(t, Config{})
			if err := c.MigrateTo(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
			if err := c.MigrateTo(t.Context(), k); err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			diffCatalogs(t, fmt.Sprintf("0 → %d → %d", k, n), want, catalog(t, c))
		})
		t.Run(fmt.Sprintf("down to %d", k), func(t *testing.T) {
			t.Parallel()
			c, _ := newClient(t, Config{})
			if err := c.MigrateTo(t.Context(), k); err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			diffCatalogs(t, fmt.Sprintf("%d → %d → %d", n, k, n), want, catalog(t, c))
		})
	}
}

func TestMigrateToZeroLeavesOnlyVersions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	if err := c.MigrateTo(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	var objects int
	q := `SELECT count(*) FROM pg_class AS r JOIN pg_namespace AS n ON n.oid = r.relnamespace
	      WHERE n.nspname = $1 AND r.relname NOT IN ('migration', 'migration_pkey')`
	if err := pool(t).QueryRow(ctx, q, c.Schema()).Scan(&objects); err != nil {
		t.Fatal(err)
	}
	var types int
	q = `SELECT count(*) FROM pg_type AS t JOIN pg_namespace AS n ON n.oid = t.typnamespace
	     WHERE n.nspname = $1 AND t.typtype = 'e'`
	if err := pool(t).QueryRow(ctx, q, c.Schema()).Scan(&types); err != nil {
		t.Fatal(err)
	}
	var versions int
	if err := pool(t).QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".migration").Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if objects != 0 || types != 0 || versions != 0 {
		t.Fatalf("after MigrateTo(0): %d relations, %d enums, %d versions left", objects, types, versions)
	}
	if err := c.MigrateTo(ctx, knownVersions(t)+1); err == nil {
		t.Fatal("MigrateTo a version this drover does not know succeeded")
	}
}

// Migrations' SQL, run by hand in order and then its Down in reverse, must make the same
// schema Migrate does and then remove it.
func TestMigrationsByHandMatchMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fresh, _ := newClient(t, Config{})
	want := catalog(t, fresh)
	c, _ := newClient(t, Config{})
	p := pool(t)
	if _, err := p.Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	steps, err := c.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range steps {
		if _, err := p.Exec(ctx, m.SQL); err != nil {
			t.Fatalf("migration %d: %v", m.Version, err)
		}
	}
	diffCatalogs(t, "Migrations by hand", want, catalog(t, c))
	for _, m := range slices.Backward(steps) {
		if _, err := p.Exec(ctx, m.Down); err != nil {
			t.Fatalf("migration %d down: %v", m.Version, err)
		}
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	diffCatalogs(t, "Migrations down by hand, then Migrate", want, catalog(t, c))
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
	} {
		got, err := parseRequires(tc.up, 2)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("parseRequires(%q) = %d, %v; want %d, error %v", tc.up, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestMigrateRefusesTransaction(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	tx, err := pool(t).Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := c.With(tx).Migrate(t.Context()); !errors.Is(err, errMigrateInTx) {
		t.Fatalf("Migrate in a transaction: err = %v", err)
	}
	if err := c.With(tx).MigrateTo(t.Context(), 1); !errors.Is(err, errMigrateInTx) {
		t.Fatalf("MigrateTo in a transaction: err = %v", err)
	}
}

// A rollback racing a process that migrates up must end, not undo each other's steps.
func TestMigrateToRacingMigrate(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	p := pool(t)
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
			if err := p.QueryRow(ctx, q, "drover.migrate."+c.Schema()).Scan(&got); err != nil {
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
	if _, err := hold.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "drover.migrate."+c.Schema()); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var down error
	wg.Go(func() { down = c.MigrateTo(ctx, 1) })
	waiting(1)
	wg.Go(func() {
		if err := c.Migrate(ctx); err != nil {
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
