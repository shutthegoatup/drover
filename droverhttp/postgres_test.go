package droverhttp_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp"
	"github.com/shutthegoatup/drover/droverhttp/droverhttptest"
)

func TestProtocolOnPostgres(t *testing.T) {
	url := os.Getenv("DROVER_TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("DROVER_TEST_DATABASE_URL is not set")
		}
		t.Skip("DROVER_TEST_DATABASE_URL is not set")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schema := fmt.Sprintf("droverhttp_test_%x", rand.Uint64())
	c, err := drover.New(pool, drover.Config{Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.DeclareQueue(t.Context(), "q", drover.QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	t.Run("a job's dependencies cross the wire", func(t *testing.T) {
		if err := c.DeclareQueue(t.Context(), "deps", drover.QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		parent, err := c.Send(t.Context(), "deps", "parent")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Send(t.Context(), "deps", "child", drover.AfterFinished(parent.ID)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.CancelJob(t.Context(), parent.ID); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger()}))
		defer srv.Close()
		hc, err := droverhttp.NewClient(srv.URL, droverhttp.ClientConfig{})
		if err != nil {
			t.Fatal(err)
		}
		jobs, err := hc.Fetch(t.Context(), "deps", 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 1 || !slices.Equal(jobs[0].DependsOn, []uuid.UUID{parent.ID}) {
			t.Fatalf("fetched %+v, want the child depending on %s", jobs, parent.ID)
		}
	})
	droverhttptest.TestProtocol(t, droverhttptest.Protocol{
		Handler:      droverhttp.NewHandler(c, droverhttp.HandlerConfig{Logger: discardLogger()}),
		Queue:        "q",
		MissingQueue: "missing",
		Add: func(t *testing.T, queue string, data any) uuid.UUID {
			sent, err := c.Send(t.Context(), queue, data)
			if err != nil {
				t.Fatal(err)
			}
			return sent.ID
		},
	})
}
