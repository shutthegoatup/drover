// Package pgtest gives tests the database in DROVER_TEST_DATABASE_URL.
package pgtest

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Tests that need Postgres read DROVER_TEST_DATABASE_URL. Without it they skip, unless CI
// is set, where they fail.
var testPool = sync.OnceValues(func() (*pgxpool.Pool, error) {
	url := os.Getenv("DROVER_TEST_DATABASE_URL")
	if url == "" {
		return nil, nil
	}
	return pgxpool.New(context.Background(), url)
})

// Pool returns a pool on the test database, or skips the test without one.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	p, err := testPool()
	if err != nil {
		t.Fatal(err)
	}
	if p == nil {
		if os.Getenv("CI") != "" {
			t.Fatal("DROVER_TEST_DATABASE_URL is not set")
		}
		t.Skip("DROVER_TEST_DATABASE_URL is not set")
	}
	return p
}

// SkipOnYugabyte skips a test that needs what YugabyteDB lacks, saying why.
func SkipOnYugabyte(t testing.TB, why string) {
	t.Helper()
	var version string
	if err := Pool(t).QueryRow(t.Context(), "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(version, "-YB-") {
		t.Skip("YugabyteDB " + why)
	}
}

// Schema returns the name of a schema for the test, which drops it when it ends. The caller
// makes it.
func Schema(t testing.TB) string {
	t.Helper()
	p := Pool(t)
	name := fmt.Sprintf("drover_test_%x", rand.Uint64())
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+name+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	return name
}
