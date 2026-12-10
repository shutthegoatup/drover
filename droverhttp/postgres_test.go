package droverhttp_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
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
