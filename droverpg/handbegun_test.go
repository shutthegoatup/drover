package droverpg

import (
	"context"
	"testing"

	"github.com/shutthegoatup/drover"
)

// A client bound to a connection on which the caller sent BEGIN runs in the caller's
// transaction: a statement drover wraps in its own transaction must not commit the caller's
// early, so rolling the caller's back undoes it.
func TestHandBegunTransactionIsTheCallers(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		run   func(context.Context, *Client, *drover.RawJob) error
		check func(context.Context, *testing.T, *Client, *drover.RawJob)
	}{
		"fail": {
			func(ctx context.Context, c *Client, j *drover.RawJob) error {
				return c.Fail(ctx, j.Lease(), drover.Failure{})
			},
			stillRunning,
		},
		"cancel": {
			func(ctx context.Context, c *Client, j *drover.RawJob) error { return c.Cancel(ctx, j.Lease(), nil) },
			stillRunning,
		},
		"delete queue": {
			func(ctx context.Context, c *Client, _ *drover.RawJob) error { return c.DeleteQueue(ctx, "q") },
			func(ctx context.Context, t *testing.T, c *Client, _ *drover.RawJob) {
				if _, err := c.Queue(ctx, "q"); err != nil {
					t.Errorf("queue gone after the caller rolled back: %v", err)
				}
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			c, _ := newClient(t, Config{})
			declare(t, c, "q", QueueConfig{})
			send(t, c, "q", 1)
			jobs, err := c.Fetch(ctx, "q", 1)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("fetched %d jobs, err %v", len(jobs), err)
			}
			conn, err := pool(t).Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
				t.Fatal(err)
			}
			if err := tc.run(ctx, c.With(conn), jobs[0]); err != nil {
				t.Fatal(err)
			}
			if conn.Conn().PgConn().TxStatus() != 'T' {
				t.Error("the caller's transaction ended")
			}
			if _, err := conn.Exec(ctx, "ROLLBACK"); err != nil {
				t.Fatal(err)
			}
			tc.check(ctx, t, c, jobs[0])
		})
	}
}

func stillRunning(ctx context.Context, t *testing.T, c *Client, j *drover.RawJob) {
	t.Helper()
	got, err := c.GetJob(ctx, j.ID)
	if err != nil || got.State != drover.StateRunning {
		t.Errorf("job %+v, err %v; want it still running after the caller rolled back", got, err)
	}
}
