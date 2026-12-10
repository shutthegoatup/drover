package drover

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// catalog describes every object in c's schema in a form that does not depend on the
// schema's name or the order the objects were made in, so that two schemas reached by
// different routes can be compared.
func catalog(t *testing.T, c *Client) string {
	t.Helper()
	queries := []string{
		`SELECT format('column %s.%s %s null=%s default=%s', c.table_name, c.column_name, c.udt_name, c.is_nullable, coalesce(c.column_default, '-'))
		 FROM information_schema.columns AS c WHERE c.table_schema = $1`,
		`SELECT format('index %s %s', i.indexname, i.indexdef) FROM pg_indexes AS i WHERE i.schemaname = $1`,
		`SELECT format('constraint %s.%s %s', r.relname, k.conname, pg_get_constraintdef(k.oid))
		 FROM pg_constraint AS k JOIN pg_class AS r ON r.oid = k.conrelid JOIN pg_namespace AS n ON n.oid = r.relnamespace
		 WHERE n.nspname = $1`,
		`SELECT format('type %s %s', t.typname, coalesce((
		     SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) FROM pg_enum AS e WHERE e.enumtypid = t.oid), '-'))
		 FROM pg_type AS t JOIN pg_namespace AS n ON n.oid = t.typnamespace
		 WHERE n.nspname = $1 AND t.typtype IN ('e', 'd', 'c') AND t.typrelid = 0`,
		`SELECT format('function %s', pg_get_functiondef(p.oid))
		 FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = $1`,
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
	versions, err := pool(t).Query(t.Context(), "SELECT format('version %s breaking=%s', version, breaking) FROM "+c.Schema()+".migration")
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
