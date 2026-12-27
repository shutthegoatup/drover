// Command previous runs the last released drover against a schema, for TestPreviousRelease
// in the root module: a rolling deploy runs it beside the drover being built. It is a
// module of its own so that it can require that release.
//
//	previous version
//	previous known <schema>   print how many schema versions the release knows
//	previous before <schema>  migrate, then send jobs the new drover will find
//	previous after <schema>   migrate again, then work beside the new drover
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime/debug"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/droverpg"
)

// Exit statuses TestPreviousRelease tells apart.
const (
	exitFailed  = 1
	exitRefused = 3 // Migrate refused the newer schema
)

const queue = "previous"

func main() {
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(droverVersion())
		return
	}
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: previous version | known|before|after <schema>")
		os.Exit(2)
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DROVER_TEST_DATABASE_URL"))
	if err != nil {
		fail(err)
	}
	defer pool.Close()
	c, err := droverpg.New(pool, droverpg.Config{Schema: os.Args[2]})
	if err != nil {
		fail(err)
	}
	mg, err := drovermigrate.New(pool, drovermigrate.Config{Schema: os.Args[2]})
	if err != nil {
		fail(err)
	}
	switch os.Args[1] {
	case "known":
		var steps []drovermigrate.Migration
		steps, err = mg.Migrations()
		fmt.Println(len(steps))
	case "before":
		err = before(ctx, mg, c)
	case "after":
		err = after(ctx, mg, c)
	default:
		err = fmt.Errorf("unknown phase %q", os.Args[1])
	}
	if errors.Is(err, drovermigrate.ErrSchemaVersion) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitRefused)
	}
	if err != nil {
		fail(err)
	}
}

func before(ctx context.Context, mg *drovermigrate.Migrator, c *droverpg.Client) error {
	if err := mg.Migrate(ctx); err != nil {
		return err
	}
	if err := c.DeclareQueue(ctx, queue, droverpg.QueueConfig{}); err != nil {
		return err
	}
	for i := range 3 {
		if _, err := c.Send(ctx, queue, i); err != nil {
			return err
		}
	}
	return nil
}

// after works the jobs both drovers sent, settling some each way.
func after(ctx context.Context, mg *drovermigrate.Migrator, c *droverpg.Client) error {
	if err := mg.Migrate(ctx); err != nil {
		return err
	}
	if _, err := c.Send(ctx, queue, "sent after"); err != nil {
		return err
	}
	jobs, err := c.Fetch(ctx, queue, 10)
	if err != nil {
		return err
	}
	if len(jobs) < 4 {
		return fmt.Errorf("fetched %d jobs, want at least 4", len(jobs))
	}
	for i, j := range jobs {
		if i == 0 {
			if err := c.Fail(ctx, j.Lease(), drover.Failure{Error: json.RawMessage(`{"message":"no"}`)}); err != nil {
				return fmt.Errorf("fail: %w", err)
			}
			continue
		}
		if err := c.Complete(ctx, j.Lease(), nil); err != nil {
			return fmt.Errorf("complete: %w", err)
		}
	}
	if _, err := c.Depth(ctx, queue); err != nil {
		return fmt.Errorf("depth: %w", err)
	}
	if _, err := c.ListJobs(ctx, queue, drover.StateCompleted, droverpg.ListOptions{}); err != nil {
		return fmt.Errorf("list: %w", err)
	}
	return droverpg.NewSupervisor(c, droverpg.SupervisorConfig{}).RunOnce(ctx)
}

func droverVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, d := range info.Deps {
		if d.Path != "github.com/shutthegoatup/drover" {
			continue
		}
		if d.Replace != nil {
			return d.Version + " replaced by " + d.Replace.Path
		}
		return d.Version
	}
	return "unknown"
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(exitFailed)
}
