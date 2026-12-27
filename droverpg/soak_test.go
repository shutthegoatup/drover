package droverpg

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shutthegoatup/drover"
)

// TestSoak sends, claims and completes jobs at a steady rate for DROVER_SOAK_DURATION
// (default 2m), deleting them DROVER_SOAK_RETENTION (default 30s) after they finish, and
// logs claim latency and the job table's dead tuples as it goes. For the middle third it
// holds a transaction open, as a long report or a stuck session would, so that vacuum
// cannot reclaim what dies meanwhile. DROVER_SOAK_RATE sets jobs a second (default 2,000);
// DROVER_SOAK_STORAGE, storage parameters set on the job table first, such as
// "autovacuum_vacuum_scale_factor = 0.01". It loads the database for minutes, so it runs
// only with DROVER_TEST_SOAK set.
func TestSoak(t *testing.T) {
	if os.Getenv("DROVER_TEST_SOAK") == "" {
		t.Skip("DROVER_TEST_SOAK is not set")
	}
	duration := envDuration(t, "DROVER_SOAK_DURATION", 2*time.Minute)
	retention := envDuration(t, "DROVER_SOAK_RETENTION", 30*time.Second)
	rate := 2000
	if v := os.Getenv("DROVER_SOAK_RATE"); v != "" {
		var err error
		if rate, err = strconv.Atoi(v); err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	p := pool(t)
	schema := fmt.Sprintf("drover_soak_%x", rand.Uint64())
	c, err := New(p, Config{Schema: schema, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := migrator(t, c).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if storage := os.Getenv("DROVER_SOAK_STORAGE"); storage != "" {
		if _, err := p.Exec(ctx, "ALTER TABLE "+schema+".job SET ("+storage+")"); err != nil {
			t.Fatal(err)
		}
	}
	declare(t, c, "q", QueueConfig{Retention: retention})

	run, stop := context.WithTimeout(ctx, duration)
	defer stop()
	var wg sync.WaitGroup
	sup := NewSupervisor(c, SupervisorConfig{RetainInterval: 5 * time.Second})
	wg.Go(func() { _ = sup.Run(run) })

	const batch = 50
	wg.Go(func() {
		tick := time.NewTicker(time.Second * batch / time.Duration(rate))
		defer tick.Stop()
		msgs := make([]drover.Message, batch)
		for i := range msgs {
			msgs[i] = drover.Message{Queue: "q", Data: map[string]int{"n": i}}
		}
		for {
			select {
			case <-run.Done():
				return
			case <-tick.C:
			}
			if _, err := c.SendMany(run, msgs...); err != nil && run.Err() == nil {
				t.Error(err)
				return
			}
		}
	})

	var mu sync.Mutex
	var latencies []time.Duration
	var done atomic.Int64
	for range 8 {
		wg.Go(func() {
			for run.Err() == nil {
				start := time.Now()
				jobs, err := c.Fetch(run, "q", 10)
				took := time.Since(start)
				if err != nil {
					if run.Err() == nil {
						t.Error(err)
					}
					return
				}
				mu.Lock()
				latencies = append(latencies, took)
				mu.Unlock()
				for _, j := range jobs {
					if err := c.Complete(run, j.Lease(), nil); err != nil && run.Err() == nil {
						t.Error(err)
						return
					}
				}
				done.Add(int64(len(jobs)))
				if len(jobs) == 0 {
					time.Sleep(10 * time.Millisecond)
				}
			}
		})
	}

	wg.Go(func() {
		select {
		case <-run.Done():
			return
		case <-time.After(duration / 3):
		}
		hold, err := p.Begin(run)
		if err != nil {
			return
		}
		defer func() { _ = hold.Rollback(context.Background()) }()
		// A snapshot taken now is what holds vacuum back, not the open transaction alone.
		if _, err := hold.Exec(run, "SELECT txid_current()"); err != nil {
			return
		}
		t.Log("holding a transaction open")
		select {
		case <-run.Done():
		case <-time.After(duration / 3):
		}
		t.Log("released it")
	})

	t.Logf("%6s %8s %9s %9s %10s %10s", "at", "jobs/s", "p50", "p99", "live", "dead")
	every := 10 * time.Second
	tick := time.NewTicker(every)
	defer tick.Stop()
	began := time.Now()
	var last int64
	for run.Err() == nil {
		select {
		case <-run.Done():
		case <-tick.C:
			mu.Lock()
			window := latencies
			latencies = nil
			mu.Unlock()
			var live, dead int64
			if err := p.QueryRow(ctx, `SELECT n_live_tup, n_dead_tup FROM pg_stat_user_tables
				WHERE schemaname = $1 AND relname = 'job'`, schema).Scan(&live, &dead); err != nil {
				t.Fatal(err)
			}
			n := done.Load()
			t.Logf("%6s %8d %9s %9s %10d %10d", time.Since(began).Round(time.Second),
				(n-last)/int64(every/time.Second), quantile(window, 0.5), quantile(window, 0.99), live, dead)
			last = n
		}
	}
	wg.Wait()
}

func quantile(d []time.Duration, q float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	slices.Sort(d)
	return d[int(q*float64(len(d)-1))].Round(10 * time.Microsecond)
}

func envDuration(t *testing.T, name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return d
}
