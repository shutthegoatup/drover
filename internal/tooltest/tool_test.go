// Package tooltest applies drover's migrations with the tools MigrationFiles writes for,
// and checks that each makes the schema Migrate makes. It is a module of its own so that
// drover does not depend on those tools.
package tooltest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	tern "github.com/jackc/tern/v2/migrate"
	"github.com/pressly/goose/v3"

	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/internal/schematest"
)

func databaseURL(t *testing.T) string {
	url := os.Getenv("DROVER_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("DROVER_TEST_DATABASE_URL is not set")
	}
	return url
}

// schema names a schema of the test's own, dropped when it ends.
func schema(t *testing.T, p *pgxpool.Pool) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	name := "drover_tool_" + hex.EncodeToString(b)
	t.Cleanup(func() {
		_, _ = p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+name+" CASCADE")
	})
	return name
}

// tool applies a directory of migrations all the way up, then all the way down.
type tool struct {
	format drovermigrate.Format
	// table is where the tool records its own versions, in a schema of the test's own.
	up, down func(t *testing.T, url, dir, table string)
}

var tools = []tool{
	{
		format: drovermigrate.FormatGoose,
		up: func(t *testing.T, url, dir, table string) {
			if _, err := gooseProvider(t, url, dir, table).Up(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		down: func(t *testing.T, url, dir, table string) {
			if _, err := gooseProvider(t, url, dir, table).DownTo(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
		},
	},
	{
		format: drovermigrate.FormatGolangMigrate,
		up: func(t *testing.T, url, dir, table string) {
			if err := golangMigrate(t, url, dir, table).Up(); err != nil {
				t.Fatal(err)
			}
		},
		down: func(t *testing.T, url, dir, table string) {
			if err := golangMigrate(t, url, dir, table).Down(); err != nil {
				t.Fatal(err)
			}
		},
	},
	{
		format: drovermigrate.FormatTern,
		up: func(t *testing.T, url, dir, table string) {
			if err := ternMigrator(t, url, dir, table).Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		},
		down: func(t *testing.T, url, dir, table string) {
			if err := ternMigrator(t, url, dir, table).MigrateTo(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
		},
	},
}

func gooseProvider(t *testing.T, url, dir, table string) *goose.Provider {
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	p, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS(dir), goose.WithTableName(table))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func golangMigrate(t *testing.T, url, dir, table string) *migrate.Migrate {
	schema, name, _ := strings.Cut(table, ".")
	quoted := pgx.Identifier{schema, name}.Sanitize()
	m, err := migrate.New("file://"+dir,
		strings.Replace(url, "postgres://", "pgx5://", 1)+"&x-migrations-table="+quoted+"&x-migrations-table-quoted=1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = m.Close() })
	return m
}

func ternMigrator(t *testing.T, url, dir, table string) *tern.Migrator {
	conn, err := pgx.Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	m, err := tern.NewMigrator(t.Context(), conn, table)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.LoadMigrations(os.DirFS(dir)); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestToolsMakeMigratesSchema(t *testing.T) {
	url := databaseURL(t)
	p, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)

	fresh := schema(t, p)
	freshClient, err := drovermigrate.New(p, drovermigrate.Config{Schema: fresh})
	if err != nil {
		t.Fatal(err)
	}
	if err := freshClient.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	want, err := schematest.Catalog(t.Context(), p, fresh)
	if err != nil {
		t.Fatal(err)
	}

	for _, tl := range tools {
		t.Run(string(tl.format), func(t *testing.T) {
			t.Parallel()
			s, versions := schema(t, p), schema(t, p)
			if _, err := p.Exec(t.Context(), "CREATE SCHEMA "+versions); err != nil {
				t.Fatal(err)
			}
			files, err := drovermigrate.Files(s, tl.format)
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			// As a host does across upgrades: the first version's files, then the rest.
			writeFiles := func(version string) {
				t.Helper()
				for _, f := range files {
					if version == "" || strings.HasPrefix(strings.TrimLeft(f.Name, "0"), version+"_") {
						if err := os.WriteFile(filepath.Join(dir, f.Name), f.Data, 0o644); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			table := versions + ".versions"
			c, err := drovermigrate.New(p, drovermigrate.Config{Schema: s})
			if err != nil {
				t.Fatal(err)
			}
			check := func(route string) {
				t.Helper()
				got, err := schematest.Catalog(t.Context(), p, s)
				if err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Fatalf("%s: schema differs from Migrate's:\n%s", route, schematest.Diff(want, got))
				}
			}

			writeFiles("1")
			tl.up(t, url, dir, table)
			if err := c.CheckSchema(t.Context()); !errors.Is(err, drovermigrate.ErrSchemaBehind) {
				t.Fatalf("CheckSchema after only the first step: err = %v, want ErrSchemaBehind", err)
			}
			writeFiles("")
			tl.up(t, url, dir, table)
			check("up")
			if err := c.CheckSchema(t.Context()); err != nil {
				t.Fatalf("CheckSchema after %s: %v", tl.format, err)
			}
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatalf("Migrate after %s: %v", tl.format, err)
			}
			check("up, then Migrate")

			tl.down(t, url, dir, table)
			var left int
			if err := p.QueryRow(t.Context(), "SELECT count(*) FROM "+s+".migration").Scan(&left); err != nil {
				t.Fatal(err)
			}
			if left != 0 {
				t.Fatalf("after %s down, %d versions are still recorded", tl.format, left)
			}
			tl.up(t, url, dir, table)
			check("up, down, up")
		})
	}
}
