package droverpg

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/drover/internal/dbsqlc"
)

// seqScanAllowed names the statements that may read the whole job table: deleting a queue
// reads all its jobs, which no index narrows across every state, and first those of them
// others still wait for.
var seqScanAllowed = map[string]bool{"DeleteQueueJobs": true, "FinishedDependenciesOfQueue": true}

// TestPlans loads a million jobs and checks that no statement plans a sequential scan of
// the job table. It is slow, so it runs only with DROVER_TEST_PLANS set.
func TestPlans(t *testing.T) {
	if os.Getenv("DROVER_TEST_PLANS") == "" {
		t.Skip("DROVER_TEST_PLANS is not set")
	}
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	p := pool(t)
	s := c.Schema()

	// One queue holds most jobs, 999 others share the rest. Most jobs are finished. A third
	// are in one of 997 groups.
	load := fmt.Sprintf(`
		INSERT INTO %[1]s.queue (name, max_attempts, retry_delay, retry_backoff, lease, created_at, updated_at)
		SELECT 'q' || n, 5, '10s', true, '1m', now(), now() FROM generate_series(0, 999) AS n;
		INSERT INTO %[1]s.job (id, queue, state, priority, data, run_at, created_at, attempt,
			attempted_at, lease_expires_at, finished_at, key, unique_scope, unique_slot, waiting,
			group_key)
		SELECT
			gen_random_uuid(),
			CASE WHEN n %% 10 < 6 THEN 'q0' ELSE 'q' || (n %% 999 + 1) END,
			st,
			n %% 3,
			'{}',
			now() + CASE WHEN st = 'scheduled' THEN interval '1 hour' ELSE interval '0' END,
			now(),
			CASE WHEN st IN ('pending', 'scheduled', 'available') THEN 0 ELSE 1 END,
			CASE WHEN st IN ('pending', 'scheduled', 'available') THEN NULL ELSE now() END,
			CASE WHEN st = 'running' THEN now() + interval '1 minute' END,
			CASE WHEN st IN ('completed', 'failed', 'cancelled') THEN now() - (n %% 1000) * interval '1 minute' END,
			CASE WHEN n %% 5 = 0 AND st <> 'pending' THEN 'k' || n END,
			CASE WHEN n %% 5 = 0 AND st <> 'pending' THEN 'period'::%[1]s.unique_scope END,
			CASE WHEN n %% 5 = 0 AND st <> 'pending' THEN now() END,
			CASE WHEN st = 'pending' THEN 1 ELSE 0 END,
			CASE WHEN n %% 3 = 0 THEN 'g' || (n %% 997) ELSE '' END
		FROM generate_series(1, 1000000) AS n
		CROSS JOIN LATERAL (SELECT (CASE
			WHEN n %% 100 < 70 THEN 'completed'
			WHEN n %% 100 < 80 THEN 'available'
			WHEN n %% 100 < 90 THEN 'scheduled'
			WHEN n %% 100 < 91 THEN 'running'
			WHEN n %% 100 < 96 THEN 'failed'
			WHEN n %% 100 < 98 THEN 'cancelled'
			ELSE 'pending'
		END)::%[1]s.job_state AS st) AS s;
		-- Every waiting job waits for one that has not finished, as most do, so that nothing
		-- cuts short a statement that has to look at each of them.
		INSERT INTO %[1]s.job_dependency (depends_on_id, job_id, required)
		SELECT p.id, w.id, true
		FROM (SELECT id, row_number() OVER () AS n FROM %[1]s.job WHERE state = 'pending') AS w
		JOIN (SELECT id, row_number() OVER () AS n FROM %[1]s.job WHERE state = 'available') AS p USING (n);
		INSERT INTO %[1]s.job_attempt (job_id, attempt, started_at, ended_at, outcome)
		SELECT id, a, now(), now(), 'failed'
		FROM %[1]s.job CROSS JOIN generate_series(1, 2) AS a
		WHERE state IN ('completed', 'failed', 'cancelled');
		ANALYZE %[1]s.job;
		INSERT INTO %[1]s.job_log (job_id, attempt, seq, at, log)
		SELECT job_id, attempt, s, now(), 'a line of the log' FROM %[1]s.job_attempt
		CROSS JOIN generate_series(0, 2) AS s;
		ANALYZE %[1]s.job_attempt;
		ANALYZE %[1]s.job_log;
		ANALYZE %[1]s.job_dependency;
		ANALYZE %[1]s.queue;`, s)
	if _, err := p.Exec(ctx, load); err != nil {
		t.Fatal(err)
	}

	conn, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SET plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatal(err)
	}
	param := regexp.MustCompile(`\$(\d+)`)
	names := slices.Sorted(func(yield func(string) bool) {
		for name := range dbsqlc.JobQueries {
			if !yield(name) {
				return
			}
		}
	})
	for _, name := range names {
		sql := c.sql.Rewrite(dbsqlc.JobQueries[name])
		n := 0
		for _, m := range param.FindAllStringSubmatch(sql, -1) {
			var i int
			fmt.Sscan(m[1], &i)
			n = max(n, i)
		}
		stmt := "plan_" + strings.ToLower(name)
		if _, err := conn.Exec(ctx, "PREPARE "+stmt+" AS "+sql); err != nil {
			t.Errorf("%s: prepare: %v", name, err)
			continue
		}
		args := strings.TrimSuffix(strings.Repeat("NULL,", n), ",")
		var plan json.RawMessage
		if err := conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) EXECUTE "+stmt+"("+args+")").Scan(&plan); err != nil {
			t.Errorf("%s: explain: %v", name, err)
			continue
		}
		var scans []string
		walkPlan(plan, func(node map[string]any) {
			rel, _ := node["Relation Name"].(string)
			idx, _ := node["Index Name"].(string)
			if rel != "job" && rel != "job_attempt" && rel != "job_log" && !strings.HasPrefix(idx, "job_") {
				return
			}
			kind, _ := node["Node Type"].(string)
			scans = append(scans, strings.TrimSpace(kind+" "+idx))
			if kind == "Seq Scan" && !seqScanAllowed[name] {
				t.Errorf("%s: sequential scan of %s", name, rel)
			}
		})
		t.Logf("%-16s %s", name, strings.Join(scans, ", "))
	}
	checkGroupedClaimCost(t, conn.Conn(), s)
	checkRateLimitedClaimCost(t, conn.Conn(), s)
}

// checkGroupedClaimCost runs the claim on a queue of its own whose first group, at its limit,
// has a backlog at the head of the queue, and checks that the claim reads past it, not
// through it. The queue's other groups have room, so the claim passes one full group only.
func checkGroupedClaimCost(t *testing.T, conn *pgx.Conn, schema string) {
	ctx := t.Context()
	backlog := fmt.Sprintf(`
		INSERT INTO %[1]s.queue (name, max_attempts, retry_delay, retry_backoff, lease, created_at,
			updated_at, max_running_per_group)
		VALUES ('grouped', 5, '10s', true, '1m', now(), now(), 1);
		INSERT INTO %[1]s.job (id, queue, state, priority, data, run_at, created_at, group_key)
		SELECT gen_random_uuid(), 'grouped', 'available', 5, '{}', now(), now(), 'aaa'
		FROM generate_series(1, 300000);
		INSERT INTO %[1]s.job (id, queue, state, priority, data, run_at, created_at, attempt,
			attempted_at, lease_expires_at, group_key)
		VALUES (gen_random_uuid(), 'grouped', 'running', 5, '{}', now(), now(), 1, now(),
			now() + interval '1 minute', 'aaa');
		INSERT INTO %[1]s.job (id, queue, state, priority, data, run_at, created_at, group_key)
		SELECT gen_random_uuid(), 'grouped', 'available', 0, '{}', now(), now(), 'zzz' || n
		FROM generate_series(1, 20) AS n;
		ANALYZE %[1]s.job;`, schema)
	if _, err := conn.Exec(ctx, backlog); err != nil {
		t.Fatal(err)
	}
	rows, blocks, raw := explainClaim(t, conn, "grouped", 10)
	t.Logf("grouped claim: %v jobs, %d blocks", rows, blocks)
	// Reading through the backlog would visit a heap page for each of its 300,000 jobs.
	if rows != 10 || blocks > 2000 {
		t.Errorf("grouped claim took %v jobs reading %d blocks; want 10, reading past the full group's backlog\n%s", rows, blocks, raw)
	}
}

// checkRateLimitedClaimCost runs the claim on rate-limited queues with a backlog and a
// period's worth of slots, one with room and one at its rate, and checks that neither reads
// the backlog.
func checkRateLimitedClaimCost(t *testing.T, conn *pgx.Conn, schema string) {
	ctx := t.Context()
	backlog := fmt.Sprintf(`
		INSERT INTO %[1]s.queue (name, max_attempts, retry_delay, retry_backoff, lease, created_at,
			updated_at, rate_limit, rate_period, rate_ends, rate_counts)
		SELECT q.name, 5, '10s', true, '1m', now(), now(), q.rate_limit, '1 hour',
			array(SELECT now() - n * interval '1 minute' FROM generate_series(59, 0, -1) AS n),
			array_fill(10, ARRAY[60])
		FROM (VALUES ('rated', 1000), ('rated_full', 600)) AS q (name, rate_limit);
		INSERT INTO %[1]s.job (id, queue, state, priority, data, run_at, created_at)
		SELECT gen_random_uuid(), q, 'available', n %% 3, '{}', now(), now()
		FROM generate_series(1, 150000) AS n
		CROSS JOIN (VALUES ('rated'), ('rated_full')) AS v (q);
		ANALYZE %[1]s.job;
		ANALYZE %[1]s.queue;`, schema)
	if _, err := conn.Exec(ctx, backlog); err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		name string
		want float64
	}{{"rated", 10}, {"rated_full", 0}} {
		rows, blocks, raw := explainClaim(t, conn, q.name, 10)
		t.Logf("%s claim: %v jobs, %d blocks", q.name, rows, blocks)
		if rows != q.want || blocks > 200 {
			t.Errorf("%s claim took %v jobs reading %d blocks; want %v, reading little\n%s", q.name, rows, blocks, q.want, raw)
		}
	}
}

// explainClaim runs the prepared claim on the queue in a transaction it rolls back, and
// returns how many jobs it took, the blocks it read, and its plan.
func explainClaim(t *testing.T, conn *pgx.Conn, queue string, limit int) (float64, int, json.RawMessage) {
	ctx := t.Context()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var raw json.RawMessage
	explain := fmt.Sprintf("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE plan_claimjobs(NULL, NULL, '%s', %d, '')", queue, limit)
	err = tx.QueryRow(ctx, explain).Scan(&raw)
	if err != nil {
		t.Fatal(err)
	}
	var out []struct {
		Plan struct {
			// A fraction from Postgres 18 on.
			Rows float64 `json:"Actual Rows"`
			Hit  int     `json:"Shared Hit Blocks"`
			Read int     `json:"Shared Read Blocks"`
		}
	}
	if err := json.Unmarshal(raw, &out); err != nil || len(out) != 1 {
		t.Fatalf("reading the plan: %v", err)
	}
	p := out[0].Plan
	return p.Rows, p.Hit + p.Read, raw
}

func walkPlan(raw json.RawMessage, visit func(map[string]any)) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return
	}
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if _, ok := v["Node Type"]; ok {
				visit(v)
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(v)
}
