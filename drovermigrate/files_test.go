package drovermigrate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shutthegoatup/drover/internal/pgtest"
)

// A host applies the files once and never again, and tools other than Atlas do not notice
// a file that changed since. So a file, once released, must stay the same byte for byte.
// Files with no copy in testdata yet are written there with DROVER_UPDATE_GOLDEN=1; files
// that have one are never overwritten.
func TestMigrationFilesStayTheSame(t *testing.T) {
	update := os.Getenv("DROVER_UPDATE_GOLDEN") != ""
	for _, format := range Formats() {
		files, err := Files("", format)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join("testdata", string(format))
		for _, f := range files {
			path := filepath.Join(dir, f.Name)
			want, err := os.ReadFile(path)
			switch {
			case errors.Is(err, os.ErrNotExist) && update:
				if err := os.MkdirAll(dir, 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, f.Data, 0o600); err != nil {
					t.Fatal(err)
				}
			case errors.Is(err, os.ErrNotExist):
				t.Errorf("%s has no copy in testdata: run the tests with DROVER_UPDATE_GOLDEN=1 to add it", path)
			case err != nil:
				t.Fatal(err)
			case string(want) != string(f.Data):
				t.Errorf("%s changed: a host that applied it will not apply it again", path)
			}
		}
	}
}

func TestMigrationFilesUnknownFormat(t *testing.T) {
	if _, err := Files("", "flyway"); err == nil {
		t.Fatal("MigrationFiles accepted an unknown format")
	}
}

// Each step written for other tooling takes Migrate's lock first, so Migrate waits for it.
func TestMigrationStepsTakeMigratesLock(t *testing.T) {
	t.Parallel()
	mg := newMigrator(t)
	steps, err := mg.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{steps[0].SQL, steps[len(steps)-1].Down} {
		lock, _, _ := strings.Cut(sql, ";")
		tx, err := pgtest.Pool(t).Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(t.Context(), lock); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		err = mg.Migrate(ctx)
		cancel()
		_ = tx.Rollback(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Migrate while %q is held: err = %v, want it to wait", lock, err)
		}
	}
}

func TestCheckSchema(t *testing.T) {
	t.Parallel()
	mg := newMigrator(t)
	if err := mg.CheckSchema(t.Context()); err != nil {
		t.Fatalf("CheckSchema after Migrate: %v", err)
	}
	if err := mg.MigrateTo(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if err := mg.CheckSchema(t.Context()); !errors.Is(err, ErrSchemaBehind) {
		t.Fatalf("CheckSchema one step behind: err = %v, want ErrSchemaBehind", err)
	}
	if _, err := pgtest.Pool(t).Exec(t.Context(), "DROP SCHEMA "+mg.schema+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	if err := mg.CheckSchema(t.Context()); !errors.Is(err, ErrSchemaBehind) {
		t.Fatalf("CheckSchema with no schema: err = %v, want ErrSchemaBehind", err)
	}
	tx, err := pgtest.Pool(t).Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := on(t, mg, tx).CheckSchema(t.Context()); !errors.Is(err, ErrSchemaBehind) {
		t.Fatalf("CheckSchema with no schema, in a transaction: err = %v, want ErrSchemaBehind", err)
	}
	if _, err := tx.Exec(t.Context(), "SELECT 1"); err != nil {
		t.Fatalf("CheckSchema aborted the caller's transaction: %v", err)
	}
	if err := mg.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	known := knownVersions(t)
	if _, err := pgtest.Pool(t).Exec(t.Context(), "INSERT INTO "+mg.schema+".migration (version, requires) VALUES ($1, $1)", known+1); err != nil {
		t.Fatal(err)
	}
	if err := mg.CheckSchema(t.Context()); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("CheckSchema on a schema requiring a newer drover: err = %v, want ErrSchemaVersion", err)
	}
	if _, err := pgtest.Pool(t).Exec(t.Context(), "UPDATE "+mg.schema+".migration SET requires = 0 WHERE version = $1", known+1); err != nil {
		t.Fatal(err)
	}
	if err := mg.CheckSchema(t.Context()); err != nil {
		t.Fatalf("CheckSchema on a newer schema this drover can run against: %v", err)
	}
}
