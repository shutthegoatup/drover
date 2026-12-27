package droverpg_test

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/droverpg"
)

type Thumbnail struct {
	Photo int `json:"photo"`
}

// Send a job, then lease and complete it by hand. A Worker does the leasing for you.
func Example() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	mg, err := drovermigrate.New(pool, drovermigrate.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := mg.Migrate(ctx); err != nil {
		log.Fatal(err)
	}

	c, err := droverpg.New(pool, droverpg.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.DeclareQueue(ctx, "thumbnails", droverpg.QueueConfig{Lease: 30 * time.Second}); err != nil {
		log.Fatal(err)
	}
	if _, err := c.Send(ctx, "thumbnails", Thumbnail{Photo: 42}); err != nil {
		log.Fatal(err)
	}

	jobs, err := c.Fetch(ctx, "thumbnails", 1)
	if err != nil {
		log.Fatal(err)
	}
	for _, j := range jobs {
		if err := c.Complete(ctx, j.Lease(), nil); errors.Is(err, drover.ErrLeaseLost) {
			log.Printf("job %s was claimed again before it finished", j.ID)
		}
	}
}

// A job sent through a client bound to a transaction exists only if the transaction
// commits, so it cannot outrun the rows it is about.
func ExampleClient_With() {
	ctx := context.Background()
	var (
		pool *pgxpool.Pool
		c    *droverpg.Client
	)

	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var photo int
		if err := tx.QueryRow(ctx, "INSERT INTO photo DEFAULT VALUES RETURNING id").Scan(&photo); err != nil {
			return err
		}
		_, err := c.With(tx).Send(ctx, "thumbnails", Thumbnail{Photo: photo})
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
}

func ExampleClient_Send_options() {
	ctx := context.Background()
	var c *droverpg.Client

	// At most one job for the photo waits at a time; a second send is a duplicate.
	sent, err := c.Send(ctx, "thumbnails", Thumbnail{Photo: 42},
		drover.UniqueWhileQueued("photo:42"),
		drover.After(time.Minute),
		drover.Priority(10),
	)
	if err != nil {
		log.Fatal(err)
	}
	if sent.Duplicate {
		log.Print("already queued")
	}
}

func ExampleClient_PutSchedule() {
	ctx := context.Background()
	var c *droverpg.Client

	err := c.PutSchedule(ctx, droverpg.Schedule{
		Name:     "nightly-report",
		Queue:    "reports",
		Cron:     "0 2 * * *",
		TimeZone: "Europe/London",
		Data:     []byte(`{"kind":"nightly"}`),
	})
	if err != nil {
		log.Fatal(err)
	}
}

// Run a supervisor on its own when no worker on a *droverpg.Client does, as when every
// worker leases over HTTP.
func ExampleSupervisor() {
	ctx := context.Background()
	var c *droverpg.Client

	s := droverpg.NewSupervisor(c, droverpg.SupervisorConfig{
		OnPass: func(_ context.Context, p droverpg.PassInfo) {
			// Count p.Rows by p.Pass; alert on p.Err.
		},
	})
	if err := s.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
