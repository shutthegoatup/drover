-- Every statement that reads the clock takes an optional now, which only tests set.

-- name: InsertJobs :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
input AS (
    SELECT
        generate_subscripts(@id::uuid[], 1) AS ord,
        unnest(@id::uuid[]) AS id,
        unnest(@queue::text[]) AS queue,
        unnest(@priority::integer[]) AS priority,
        unnest(@data::jsonb[]) AS data,
        unnest(@run_at::timestamptz[]) AS run_at,
        unnest(@absolute::boolean[]) AS absolute,
        unnest(@delay::interval[]) AS delay,
        unnest(@max_attempts::integer[]) AS max_attempts,
        unnest(@key::text[]) AS key,
        unnest(@unique_scope::text[]) AS unique_scope,
        unnest(@unique_period::interval[]) AS unique_period,
        unnest(@trace::jsonb[]) AS trace,
        unnest(@tags::jsonb[]) AS tags,
        unnest(@group_key::text[]) AS group_key
),
inserted AS (
    INSERT INTO /* TEMPLATE: schema */job AS j (
        id, queue, state, priority, data, run_at, max_attempts, key, unique_scope, unique_slot,
        trace, tags, group_key, created_at
    )
    SELECT
        i.id,
        i.queue,
        CASE WHEN t.run_at > c.now THEN 'scheduled' ELSE 'available' END::/* TEMPLATE: schema */job_state,
        i.priority,
        i.data,
        t.run_at,
        nullif(i.max_attempts, 0),
        nullif(i.key, ''),
        nullif(i.unique_scope, '')::/* TEMPLATE: schema */unique_scope,
        CASE WHEN i.unique_scope = 'period' THEN date_bin(i.unique_period, c.now, 'epoch') END,
        i.trace,
        CASE WHEN jsonb_array_length(i.tags) > 0 THEN ARRAY(
            SELECT g.tag FROM jsonb_array_elements_text(i.tags) WITH ORDINALITY AS g (tag, n) ORDER BY g.n
        ) END,
        i.group_key,
        c.now
    FROM input AS i
    JOIN /* TEMPLATE: schema */queue AS q ON q.name = i.queue
    CROSS JOIN clock AS c
    CROSS JOIN LATERAL (
        SELECT CASE WHEN i.absolute THEN i.run_at ELSE c.now + i.delay END AS run_at
    ) AS t
    WHERE NOT EXISTS (
        SELECT FROM input AS m
        WHERE NOT EXISTS (SELECT FROM /* TEMPLATE: schema */queue AS mq WHERE mq.name = m.queue)
    )
    -- Within a batch, the first message holding a key wins.
    ORDER BY i.ord
    ON CONFLICT DO NOTHING
    RETURNING j.id
)
SELECT
    i.id::uuid AS id,
    (q.name IS NOT NULL)::boolean AS queue_exists,
    (ins.id IS NOT NULL)::boolean AS inserted,
    coalesce(CASE WHEN i.unique_scope = 'period' THEN date_bin(i.unique_period, c.now, 'epoch') END, 'epoch')::timestamptz AS unique_slot
FROM input AS i
CROSS JOIN clock AS c
LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = i.queue
LEFT JOIN inserted AS ins ON ins.id = i.id;

-- InsertJobs, for a batch in which some job depends on others: kept apart so that a
-- batch without dependencies does not pay to plan them.
-- name: InsertDependentJobs :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
input AS (
    SELECT
        generate_subscripts(@id::uuid[], 1) AS ord,
        unnest(@id::uuid[]) AS id,
        unnest(@queue::text[]) AS queue,
        unnest(@priority::integer[]) AS priority,
        unnest(@data::jsonb[]) AS data,
        unnest(@run_at::timestamptz[]) AS run_at,
        unnest(@absolute::boolean[]) AS absolute,
        unnest(@delay::interval[]) AS delay,
        unnest(@max_attempts::integer[]) AS max_attempts,
        unnest(@key::text[]) AS key,
        unnest(@unique_scope::text[]) AS unique_scope,
        unnest(@unique_period::interval[]) AS unique_period,
        unnest(@trace::jsonb[]) AS trace,
        unnest(@tags::jsonb[]) AS tags,
        unnest(@group_key::text[]) AS group_key
),
deps AS (
    SELECT
        unnest(@dep_ord::integer[]) AS ord,
        unnest(@dep_job::uuid[]) AS job_id,
        unnest(@dep_on::uuid[]) AS depends_on_id,
        unnest(@dep_required::boolean[]) AS required
),
-- Locking the jobs depended on orders this send against any settle that finishes one: the
-- settle waits until this send commits and then sees its edges, or this send waits until
-- the settle commits and then sees how the job ended.
parents AS MATERIALIZED (
    SELECT p.id, p.state
    FROM /* TEMPLATE: schema */job AS p
    WHERE p.id = ANY (@dep_on::uuid[])
    FOR SHARE
),
dep_status AS (
    SELECT
        d.ord,
        d.job_id,
        d.depends_on_id,
        d.required,
        CASE
            WHEN p.state = 'completed' THEN 'met'
            WHEN p.state IN ('failed', 'cancelled') THEN CASE WHEN d.required THEN 'broken' ELSE 'met' END
            WHEN p.id IS NOT NULL THEN 'waiting'
            WHEN EXISTS (SELECT FROM input AS b WHERE b.id = d.depends_on_id) THEN 'waiting'
            ELSE 'missing'
        END AS status
    FROM deps AS d
    LEFT JOIN parents AS p ON p.id = d.depends_on_id
),
tally AS (
    SELECT
        s.job_id,
        array_agg(s.depends_on_id ORDER BY s.ord) AS depends_on,
        count(*) FILTER (WHERE s.status = 'waiting')::integer AS waiting,
        (array_agg(s.depends_on_id ORDER BY s.ord) FILTER (WHERE s.status = 'broken'))[1] AS broken,
        (array_agg(s.depends_on_id ORDER BY s.ord) FILTER (WHERE s.status = 'missing'))[1] AS missing
    FROM dep_status AS s
    GROUP BY s.job_id
),
inserted AS (
    INSERT INTO /* TEMPLATE: schema */job AS j (
        id, queue, state, priority, data, run_at, max_attempts, key, unique_scope, unique_slot,
        trace, tags, group_key, created_at, depends_on, waiting, finished_at, error
    )
    SELECT
        i.id,
        i.queue,
        CASE
            WHEN d.broken IS NOT NULL THEN 'cancelled'
            WHEN d.waiting > 0 THEN 'pending'
            WHEN t.run_at > c.now THEN 'scheduled'
            ELSE 'available'
        END::/* TEMPLATE: schema */job_state,
        i.priority,
        i.data,
        t.run_at,
        nullif(i.max_attempts, 0),
        nullif(i.key, ''),
        nullif(i.unique_scope, '')::/* TEMPLATE: schema */unique_scope,
        CASE WHEN i.unique_scope = 'period' THEN date_bin(i.unique_period, c.now, 'epoch') END,
        i.trace,
        CASE WHEN jsonb_array_length(i.tags) > 0 THEN ARRAY(
            SELECT g.tag FROM jsonb_array_elements_text(i.tags) WITH ORDINALITY AS g (tag, n) ORDER BY g.n
        ) END,
        i.group_key,
        c.now,
        d.depends_on,
        CASE WHEN d.broken IS NULL THEN coalesce(d.waiting, 0) ELSE 0 END,
        CASE WHEN d.broken IS NOT NULL THEN c.now END,
        CASE WHEN d.broken IS NOT NULL THEN
            jsonb_build_object('message', 'dependency ' || d.broken || ' did not complete')
        END
    FROM input AS i
    JOIN /* TEMPLATE: schema */queue AS q ON q.name = i.queue
    CROSS JOIN clock AS c
    CROSS JOIN LATERAL (
        SELECT CASE WHEN i.absolute THEN i.run_at ELSE c.now + i.delay END AS run_at
    ) AS t
    LEFT JOIN tally AS d ON d.job_id = i.id
    WHERE NOT EXISTS (
        SELECT FROM input AS m
        WHERE NOT EXISTS (SELECT FROM /* TEMPLATE: schema */queue AS mq WHERE mq.name = m.queue)
    )
        AND NOT EXISTS (SELECT FROM tally AS m WHERE m.missing IS NOT NULL)
    -- Within a batch, the first message holding a key wins.
    ORDER BY i.ord
    ON CONFLICT DO NOTHING
    RETURNING j.id, j.state
),
edges AS (
    INSERT INTO /* TEMPLATE: schema */job_dependency (depends_on_id, job_id, required)
    SELECT s.depends_on_id, s.job_id, s.required
    FROM dep_status AS s
    JOIN inserted AS ins ON ins.id = s.job_id
    WHERE ins.state = 'pending' AND s.status = 'waiting'
)
SELECT
    i.id::uuid AS id,
    (q.name IS NOT NULL)::boolean AS queue_exists,
    (ins.id IS NOT NULL)::boolean AS inserted,
    coalesce(ins.state = 'cancelled', false)::boolean AS cancelled,
    coalesce(t.missing, '00000000-0000-0000-0000-000000000000')::uuid AS missing_dependency,
    coalesce(CASE WHEN i.unique_scope = 'period' THEN date_bin(i.unique_period, c.now, 'epoch') END, 'epoch')::timestamptz AS unique_slot
FROM input AS i
CROSS JOIN clock AS c
LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = i.queue
LEFT JOIN inserted AS ins ON ins.id = i.id
LEFT JOIN tally AS t ON t.job_id = i.id;

-- The job in each duplicate's queue that took its place: the one with its id, or else the
-- one holding its key in job_unique. The slot comes from the insert, so both read one clock.
-- name: FindDuplicates :many
WITH input AS (
    SELECT
        generate_subscripts(@id::uuid[], 1) AS ord,
        unnest(@id::uuid[]) AS id,
        unnest(@queue::text[]) AS queue,
        unnest(@key::text[]) AS key,
        unnest(@has_slot::boolean[]) AS has_slot,
        unnest(@unique_slot::timestamptz[]) AS unique_slot
)
SELECT
    i.ord::integer AS ord,
    coalesce(
        (SELECT j.id FROM /* TEMPLATE: schema */job AS j WHERE j.id = i.id AND j.queue = i.queue),
        (SELECT j.id FROM /* TEMPLATE: schema */job AS j
            WHERE i.has_slot AND j.queue = i.queue AND j.key = i.key AND j.unique_slot = i.unique_slot
                AND CASE j.unique_scope
                    WHEN 'queued' THEN j.attempt = 0 AND j.state IN ('scheduled', 'available')
                    WHEN 'unfinished' THEN j.state IN ('scheduled', 'available', 'running')
                    WHEN 'period' THEN j.state <> 'cancelled'
                END),
        (SELECT j.id FROM /* TEMPLATE: schema */job AS j
            WHERE NOT i.has_slot AND j.queue = i.queue AND j.key = i.key AND j.unique_slot IS NULL
                AND CASE j.unique_scope
                    WHEN 'queued' THEN j.attempt = 0 AND j.state IN ('scheduled', 'available')
                    WHEN 'unfinished' THEN j.state IN ('scheduled', 'available', 'running')
                    WHEN 'period' THEN j.state <> 'cancelled'
                END),
        '00000000-0000-0000-0000-000000000000'
    )::uuid AS holder
FROM input AS i
ORDER BY i.ord;

-- A debounced send replaces the payload, run time, tags and group of the job that holds its
-- key until first claimed, or inserts a new one.
-- name: DebounceJob :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
upserted AS (
    INSERT INTO /* TEMPLATE: schema */job AS j (
        id, queue, state, priority, data, run_at, max_attempts, key, unique_scope, trace, tags,
        group_key, created_at
    )
    SELECT
        @id::uuid,
        q.name,
        CASE WHEN t.run_at > c.now THEN 'scheduled' ELSE 'available' END::/* TEMPLATE: schema */job_state,
        @priority::integer,
        @data::jsonb,
        t.run_at,
        sqlc.narg('max_attempts')::integer,
        @key::text,
        'queued',
        sqlc.narg('trace')::jsonb,
        sqlc.narg('tags')::text[],
        @group_key::text,
        c.now
    FROM /* TEMPLATE: schema */queue AS q
    CROSS JOIN clock AS c
    CROSS JOIN LATERAL (
        SELECT CASE WHEN @absolute::boolean THEN @run_at::timestamptz ELSE c.now + @delay::interval END AS run_at
    ) AS t
    WHERE q.name = @queue::text
    ON CONFLICT (queue, key, unique_slot) WHERE CASE unique_scope
        WHEN 'queued' THEN attempt = 0 AND state IN ('scheduled', 'available')
        WHEN 'unfinished' THEN state IN ('scheduled', 'available', 'running')
        WHEN 'period' THEN state <> 'cancelled'
    END
    DO UPDATE SET
        state = excluded.state,
        priority = excluded.priority,
        data = excluded.data,
        run_at = excluded.run_at,
        max_attempts = excluded.max_attempts,
        trace = excluded.trace,
        tags = excluded.tags,
        group_key = excluded.group_key
    WHERE j.unique_scope = 'queued' AND j.attempt = 0
    RETURNING j.id
)
SELECT
    EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */queue AS e WHERE e.name = @queue::text
    )::boolean AS queue_exists,
    coalesce((SELECT u.id FROM upserted AS u), '00000000-0000-0000-0000-000000000000')::uuid AS id;

-- Runs before ClaimJobs in the same transaction. On a queue with max_running,
-- max_running_per_group or rate_limit it takes the queue's row lock, so that ClaimJobs, a
-- later statement, counts every earlier claim.
-- name: GateQueue :one
WITH locked AS (
    SELECT l.name, l.max_running_per_group
    FROM /* TEMPLATE: schema */queue AS l
    WHERE l.name = @queue::text
        AND (
            l.max_running IS NOT NULL
            OR l.max_running_per_group IS NOT NULL
            OR l.rate_limit IS NOT NULL
        )
    FOR NO KEY UPDATE
)
SELECT
    EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */queue AS e WHERE e.name = @queue::text
    )::boolean AS queue_exists,
    EXISTS (SELECT 1 FROM locked)::boolean AS limited,
    EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */queue AS h WHERE h.name = @queue::text AND h.history
    )::boolean AS history,
    EXISTS (
        SELECT 1 FROM locked AS g WHERE g.max_running_per_group IS NOT NULL
    )::boolean AS grouped;

-- A queue without max_running_per_group takes its ready jobs in order. One with it takes
-- them a group at a time, from the first group after @after_group around to it, unkeyed
-- jobs being the group ''. Each step finds the next group with one probe of
-- job_available_group however many jobs the last one has waiting, counts that group's
-- running jobs, and takes its first jobs up to its room. A group with room yields a job,
-- so a claim takes as many steps as the jobs it takes and the groups it finds full, which
-- cannot outnumber the queue's running jobs.
-- name: ClaimJobs :many
WITH RECURSIVE clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
settings AS (
    SELECT
        t.name, t.lease, t.time_limit, t.max_running, t.max_running_per_group, t.rate_limit,
        t.rate_period, t.rate_ends, t.rate_counts
    FROM /* TEMPLATE: schema */queue AS t
    -- A paused queue has no settings row, so room is empty and nothing is picked.
    WHERE t.name = @queue AND t.paused_at IS NULL
),
-- Starts count against rate_limit until their slot ended a rate_period ago.
room AS (
    SELECT greatest(0, least(
        @max::integer,
        CASE WHEN s.max_running IS NOT NULL THEN s.max_running - (
            SELECT count(*)
            FROM /* TEMPLATE: schema */job AS r
            WHERE r.queue = s.name AND r.state = 'running'
        )::integer END,
        CASE WHEN s.rate_limit IS NOT NULL THEN s.rate_limit - (
            SELECT coalesce(sum(s.rate_counts[i]), 0)
            FROM generate_subscripts(s.rate_ends, 1) AS i
            WHERE s.rate_ends[i] > c.now - s.rate_period
        )::integer END
    )) AS n,
    s.max_running_per_group AS per_group
    FROM settings AS s
    CROSS JOIN clock AS c
),
in_order AS (
    SELECT p.id
    FROM /* TEMPLATE: schema */job AS p
    WHERE p.queue = @queue AND p.state = 'available'
    ORDER BY p.priority DESC, p.run_at, p.id
    LIMIT coalesce((SELECT r.n FROM room AS r WHERE r.per_group IS NULL), 0)
    FOR UPDATE SKIP LOCKED
),
-- The groups with ready jobs, in claim order. Wrapped says the walk has passed the last
-- group and begun again from the first, and it stops at the first group past @after_group.
-- Each OFFSET 0 keeps the planner from inlining a subquery whose probes it would then run
-- once for each reference to their result.
walk (group_key, wrapped) AS (
    SELECT n.group_key, n.wrapped
    FROM room AS r
    CROSS JOIN LATERAL (
        SELECT
            coalesce(a.next, (
                SELECT g.group_key
                FROM /* TEMPLATE: schema */job AS g
                WHERE g.queue = @queue AND g.state = 'available'
                ORDER BY g.group_key
                LIMIT 1
            )) AS group_key,
            a.next IS NULL AS wrapped
        FROM (
            SELECT (
                SELECT g.group_key
                FROM /* TEMPLATE: schema */job AS g
                WHERE g.queue = @queue AND g.state = 'available' AND g.group_key > @after_group::text
                ORDER BY g.group_key
                LIMIT 1
            ) AS next
            OFFSET 0
        ) AS a
        OFFSET 0
    ) AS n
    WHERE r.per_group IS NOT NULL
        AND n.group_key IS NOT NULL
        AND (NOT n.wrapped OR n.group_key <= @after_group::text)
    UNION ALL
    SELECT n.group_key, n.wrapped
    FROM walk AS w
    CROSS JOIN LATERAL (
        SELECT
            CASE WHEN a.next IS NULL AND NOT w.wrapped THEN (
                SELECT g.group_key
                FROM /* TEMPLATE: schema */job AS g
                WHERE g.queue = @queue AND g.state = 'available'
                ORDER BY g.group_key
                LIMIT 1
            ) ELSE a.next END AS group_key,
            w.wrapped OR a.next IS NULL AS wrapped
        FROM (
            SELECT (
                SELECT g.group_key
                FROM /* TEMPLATE: schema */job AS g
                WHERE g.queue = @queue AND g.state = 'available' AND g.group_key > w.group_key
                ORDER BY g.group_key
                LIMIT 1
            ) AS next
            OFFSET 0
        ) AS a
        OFFSET 0
    ) AS n
    WHERE n.group_key IS NOT NULL AND (NOT n.wrapped OR n.group_key <= @after_group::text)
),
-- Unkeyed jobs are limited only by the queue's room. The <> '' lets job_running_group,
-- which holds only grouped jobs, count a group's. Materialized, so that each group's
-- running jobs are counted once; it is still read only as far as candidates needs.
slots AS MATERIALIZED (
    SELECT w.group_key, CASE
        WHEN w.group_key = '' THEN @max::integer
        ELSE r.per_group - (
            SELECT count(*)
            FROM (
                SELECT 1
                FROM /* TEMPLATE: schema */job AS b
                WHERE b.queue = @queue
                    AND b.state = 'running'
                    AND b.group_key <> ''
                    AND b.group_key = w.group_key
                LIMIT r.per_group
            ) AS busy
        )::integer
    END AS room
    FROM walk AS w
    CROSS JOIN room AS r
),
-- Read without locks, so that a group whose next job is locked, by a cancel say, is passed
-- over rather than served out of order.
candidates AS (
    SELECT k.id
    FROM slots AS w
    CROSS JOIN LATERAL (
        SELECT h.id
        FROM /* TEMPLATE: schema */job AS h
        WHERE h.queue = @queue AND h.state = 'available' AND h.group_key = w.group_key
        ORDER BY h.priority DESC, h.run_at, h.id
        LIMIT w.room
    ) AS k
    LIMIT coalesce((SELECT r.n FROM room AS r WHERE r.per_group IS NOT NULL), 0)
),
-- One candidate at a time by its id: with the queue's whole set of ready ids in reach, the
-- planner would AND them with the few ids looked up and read the queue's backlog to do it.
by_group AS (
    SELECT l.id
    FROM candidates AS c
    CROSS JOIN LATERAL (
        SELECT p.id
        FROM /* TEMPLATE: schema */job AS p
        WHERE p.id = c.id AND p.state = 'available'
        FOR UPDATE SKIP LOCKED
    ) AS l
),
picked AS (
    SELECT o.id FROM in_order AS o
    UNION ALL
    SELECT g.id FROM by_group AS g
),
-- Records the starts in the latest slot while it is open, else in a new one, and drops the
-- slots that no longer count. It reads the row as updated, not settings, so that no claim's
-- starts are lost even should the queue gain its rate_limit after GateQueue looked.
rated AS (
    UPDATE /* TEMPLATE: schema */queue AS q
    SET (rate_ends, rate_counts) = (
        SELECT
            coalesce(array_agg(x.ends ORDER BY x.ends), '{}'),
            coalesce(array_agg(x.n ORDER BY x.ends), '{}')
        FROM (
            SELECT
                q.rate_ends[i] AS ends,
                q.rate_counts[i] + CASE
                    WHEN q.rate_ends[i] = l.ends AND l.ends > k.now THEN k.n ELSE 0
                END AS n
            FROM generate_subscripts(q.rate_ends, 1) AS i
            CROSS JOIN (SELECT max(e) AS ends FROM unnest(q.rate_ends) AS e) AS l
            WHERE q.rate_ends[i] > k.now - q.rate_period
            UNION ALL
            SELECT k.now + q.rate_period / 60, k.n
            FROM (SELECT max(e) AS ends FROM unnest(q.rate_ends) AS e) AS l
            WHERE l.ends IS NULL OR l.ends <= k.now
        ) AS x
    )
    FROM (
        SELECT c.now, count(*)::integer AS n
        FROM picked AS p
        CROSS JOIN clock AS c
        GROUP BY c.now
    ) AS k
    WHERE q.name = @queue AND q.rate_limit IS NOT NULL
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'running',
    attempt = j.attempt + 1,
    attempted_at = c.now,
    attempted_by = sqlc.narg('worker')::text,
    deadline_at = c.now + s.time_limit,
    lease_expires_at = least(c.now + s.lease, c.now + s.time_limit),
    outcome = NULL,
    progress = NULL
FROM picked AS p, settings AS s, clock AS c
WHERE j.id = p.id
RETURNING j.*;

-- name: ExtendLeases :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
input AS (
    SELECT
        unnest(@id::uuid[]) AS id,
        unnest(@queue::text[]) AS queue,
        unnest(@attempt::integer[]) AS attempt,
        unnest(@progress::jsonb[]) AS progress,
        unnest(@log::text[]) AS log,
        unnest(@log_seq::integer[]) AS log_seq
),
extended AS (
    UPDATE /* TEMPLATE: schema */job AS j
    SET
        lease_expires_at = least(c.now + q.lease, j.deadline_at),
        progress = coalesce(i.progress, j.progress)
    FROM input AS i, /* TEMPLATE: schema */queue AS q, clock AS c
    WHERE j.id = i.id
        AND j.queue = i.queue
        AND j.attempt = i.attempt
        AND j.state = 'running'
        AND q.name = j.queue
    RETURNING
        j.id,
        j.attempt,
        (j.lease_expires_at - c.now)::interval AS lease_left,
        (j.deadline_at IS NOT NULL)::boolean AS has_deadline,
        coalesce(j.deadline_at - c.now, '0')::interval AS deadline_left,
        q.history,
        i.log,
        i.log_seq,
        c.now
),
-- Logged only by a lease still held, and once for each chunk however often it is resent.
logged AS (
    INSERT INTO /* TEMPLATE: schema */job_log (job_id, attempt, seq, at, log)
    SELECT e.id, e.attempt, e.log_seq, e.now, e.log
    FROM extended AS e
    WHERE e.history AND e.log <> ''
    ON CONFLICT DO NOTHING
)
SELECT e.id, e.attempt, e.lease_left, e.has_deadline, e.deadline_left
FROM extended AS e;

-- name: CompleteJob :execrows
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
prior AS (
    SELECT p.id, p.state, p.attempt, p.attempted_at, p.attempted_by, coalesce(q.history, false) AS history
    FROM /* TEMPLATE: schema */job AS p
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = p.queue
    WHERE p.id = @id AND p.queue = @queue AND p.attempt = @attempt AND p.state = 'running'
    FOR UPDATE OF p
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT p.id, p.attempt, p.attempted_at, c.now, 'completed', p.attempted_by, NULL::jsonb
    FROM prior AS p
    CROSS JOIN clock AS c
    WHERE p.history AND p.state = 'running'
    ON CONFLICT DO NOTHING
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'completed',
    outcome = 'completed',
    output = sqlc.narg('output')::jsonb,
    finished_at = c.now,
    lease_expires_at = NULL
FROM clock AS c, prior AS p
WHERE j.id = p.id AND j.id = @id AND j.queue = @queue AND j.attempt = @attempt AND j.state = 'running';

-- A failed attempt goes back to the queue after the retry delay, or ends the job once the
-- retry budget is spent, sending a copy to the queue's dead-letter queue. With expired_only
-- it fails only attempts whose lease has run out, which is how the supervisor expires them.
-- name: FailJobs :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
input AS (
    SELECT
        unnest(@id::uuid[]) AS id,
        unnest(@queue::text[]) AS queue,
        unnest(@attempt::integer[]) AS attempt,
        unnest(@error::jsonb[]) AS error,
        unnest(@retry_after::interval[]) AS retry_after,
        unnest(@has_retry_after::boolean[]) AS has_retry_after,
        unnest(@dead_letter_id::uuid[]) AS dead_letter_id
),
target AS (
    SELECT
        j.id,
        j.attempt,
        i.error,
        i.dead_letter_id,
        q.dead_letter,
        -- A job whose queue is gone cannot be fetched again, so it fails for good.
        q.name IS NULL OR j.failures + 1 >= coalesce(j.max_attempts, q.max_attempts) AS exhausted,
        CASE
            WHEN i.has_retry_after THEN i.retry_after
            WHEN q.retry_backoff THEN least(
                q.retry_delay_max,
                q.retry_delay * power(2, least(j.failures, 16)) * (1 + random())
            )
            ELSE q.retry_delay
        END AS delay
    FROM input AS i
    JOIN /* TEMPLATE: schema */job AS j
        ON j.id = i.id AND j.queue = i.queue AND j.attempt = i.attempt AND j.state = 'running'
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = j.queue
    CROSS JOIN clock AS c
    WHERE NOT @expired_only::boolean OR j.lease_expires_at <= c.now
),
failed AS (
    UPDATE /* TEMPLATE: schema */job AS j
    SET
        failures = j.failures + 1,
        error = t.error,
        errors = coalesce(j.errors, '[]') || jsonb_build_array(
            jsonb_build_object('attempt', j.attempt, 'at', c.now, 'worker', j.attempted_by, 'error', t.error)
        ),
        lease_expires_at = NULL,
        outcome = CASE WHEN @expired_only::boolean THEN 'expired' ELSE 'failed' END::/* TEMPLATE: schema */attempt_outcome,
        state = CASE
            WHEN t.exhausted THEN 'failed'
            WHEN t.delay > '0' THEN 'scheduled'
            ELSE 'available'
        END::/* TEMPLATE: schema */job_state,
        run_at = CASE WHEN t.exhausted THEN j.run_at ELSE c.now + greatest(t.delay, '0') END,
        finished_at = CASE WHEN t.exhausted THEN c.now END
    FROM target AS t, clock AS c
    WHERE j.id = t.id
        AND j.attempt = t.attempt
        AND j.state = 'running'
        AND (NOT @expired_only::boolean OR j.lease_expires_at <= c.now)
    RETURNING
        j.id, j.queue, j.state, j.run_at, j.failures, j.priority, j.data, j.error, j.errors,
        j.trace, j.tags, j.group_key, j.attempt, j.attempted_at, j.attempted_by, j.outcome, t.exhausted,
        t.dead_letter, t.dead_letter_id
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT
        f.id, f.attempt, f.attempted_at, c.now, f.outcome, f.attempted_by, f.error
    FROM failed AS f
    JOIN /* TEMPLATE: schema */queue AS q ON q.name = f.queue AND q.history
    CROSS JOIN clock AS c
    ON CONFLICT DO NOTHING
),
dead AS (
    INSERT INTO /* TEMPLATE: schema */job (
        id, queue, state, priority, data, run_at, trace, tags, group_key, origin_id, origin_queue,
        origin_error, origin_errors, created_at
    )
    SELECT
        f.dead_letter_id, f.dead_letter, 'available', f.priority, f.data, c.now, f.trace, f.tags,
        f.group_key, f.id, f.queue, f.error, f.errors, c.now
    FROM failed AS f
    CROSS JOIN clock AS c
    WHERE f.exhausted AND f.dead_letter IS NOT NULL
    RETURNING origin_id
)
SELECT
    f.id::uuid AS id,
    f.state::/* TEMPLATE: schema */job_state AS state,
    f.run_at::timestamptz AS run_at,
    f.failures::integer AS failures,
    (d.origin_id IS NOT NULL)::boolean AS dead_lettered
FROM failed AS f
LEFT JOIN dead AS d ON d.origin_id = f.id;

-- name: ReleaseJob :execrows
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
prior AS (
    SELECT p.id, p.state, p.attempt, p.attempted_at, p.attempted_by, coalesce(q.history, false) AS history
    FROM /* TEMPLATE: schema */job AS p
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = p.queue
    WHERE p.id = @id AND p.queue = @queue AND p.attempt = @attempt AND p.state = 'running'
    FOR UPDATE OF p
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT p.id, p.attempt, p.attempted_at, c.now, 'released', p.attempted_by, NULL::jsonb
    FROM prior AS p
    CROSS JOIN clock AS c
    WHERE p.history AND p.state = 'running'
    ON CONFLICT DO NOTHING
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = CASE WHEN @delay::interval > '0' THEN 'scheduled' ELSE 'available' END::/* TEMPLATE: schema */job_state,
    run_at = c.now + greatest(@delay::interval, '0'),
    lease_expires_at = NULL,
    outcome = 'released'
FROM clock AS c, prior AS p
WHERE j.id = p.id AND j.id = @id AND j.queue = @queue AND j.attempt = @attempt AND j.state = 'running';

-- name: CancelLease :execrows
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
prior AS (
    SELECT p.id, p.state, p.attempt, p.attempted_at, p.attempted_by, coalesce(q.history, false) AS history
    FROM /* TEMPLATE: schema */job AS p
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = p.queue
    WHERE p.id = @id AND p.queue = @queue AND p.attempt = @attempt AND p.state = 'running'
    FOR UPDATE OF p
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT p.id, p.attempt, p.attempted_at, c.now, 'cancelled', p.attempted_by, sqlc.narg('error')::jsonb
    FROM prior AS p
    CROSS JOIN clock AS c
    WHERE p.history AND p.state = 'running'
    ON CONFLICT DO NOTHING
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'cancelled',
    outcome = 'cancelled',
    error = sqlc.narg('error')::jsonb,
    finished_at = c.now,
    lease_expires_at = NULL
FROM clock AS c, prior AS p
WHERE j.id = p.id AND j.id = @id AND j.queue = @queue AND j.attempt = @attempt AND j.state = 'running';

-- Settles the edges of jobs that have finished or been deleted: a waiting job whose last
-- edge goes becomes ready, and one that needed a job to complete that did not is
-- cancelled. It must run as a later statement than the one that finished those jobs, in
-- its transaction, so that it sees every edge sent while that statement waited for their
-- locks. Jobs that have not finished are skipped.
-- name: ReleaseDependents :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
ended AS (
    SELECT i.id, coalesce(p.state = 'completed', false) AS completed
    FROM unnest(@id::uuid[]) AS i (id)
    LEFT JOIN /* TEMPLATE: schema */job AS p ON p.id = i.id
    WHERE p.id IS NULL OR p.state IN ('completed', 'failed', 'cancelled')
),
edges AS (
    DELETE FROM /* TEMPLATE: schema */job_dependency AS e
    USING ended AS x
    WHERE e.depends_on_id = x.id
    RETURNING e.job_id, e.depends_on_id, e.required AND NOT x.completed AS broken
),
tally AS (
    SELECT
        e.job_id,
        count(*)::integer AS met,
        (array_agg(e.depends_on_id ORDER BY e.depends_on_id) FILTER (WHERE e.broken))[1] AS broken
    FROM edges AS e
    GROUP BY e.job_id
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    waiting = CASE WHEN t.broken IS NULL THEN j.waiting - t.met ELSE 0 END,
    state = CASE
        WHEN t.broken IS NOT NULL THEN 'cancelled'
        WHEN j.waiting > t.met THEN 'pending'
        WHEN j.run_at > c.now THEN 'scheduled'
        ELSE 'available'
    END::/* TEMPLATE: schema */job_state,
    finished_at = CASE WHEN t.broken IS NOT NULL THEN c.now END,
    error = CASE
        WHEN t.broken IS NOT NULL THEN
            jsonb_build_object('message', 'dependency ' || t.broken || ' did not complete')
        ELSE j.error
    END
FROM tally AS t, clock AS c
WHERE j.id = t.job_id AND j.state = 'pending'
RETURNING j.id, j.state;

-- A slice of the jobs waited for, in key order after @after up to @until, and whether each has finished
-- or no longer exists. The supervisor walks the dependency table with it, a slice a pass, to
-- release jobs a settle left waiting: one by a drover that does not know dependencies,
-- during a rolling deploy, or one in a REPEATABLE READ transaction, which cannot see a
-- dependent sent after it began. The slice is limited by edges, so a job many wait for
-- cannot make it long, and each job in it is looked up by its key in a LATERAL ... LIMIT 1
-- that the planner cannot turn into a join reading the whole job table.
-- name: DependencySlice :many
SELECT
    w.depends_on_id::uuid AS depends_on_id,
    w.edges::integer AS edges,
    (p.state IS NULL OR p.state IN ('completed', 'failed', 'cancelled'))::boolean AS finished
FROM (
    SELECT e.depends_on_id, count(*) AS edges
    FROM (
        SELECT d.depends_on_id
        FROM /* TEMPLATE: schema */job_dependency AS d
        WHERE d.depends_on_id > @after::uuid AND d.depends_on_id <= @until::uuid
        ORDER BY d.depends_on_id
        LIMIT @max
    ) AS e
    GROUP BY e.depends_on_id
) AS w
LEFT JOIN LATERAL (
    SELECT j.state FROM /* TEMPLATE: schema */job AS j WHERE j.id = w.depends_on_id LIMIT 1
) AS p ON true
ORDER BY w.depends_on_id;

-- Jobs of a queue that have finished while others still wait for them, to release before
-- the queue's jobs are deleted and their outcome with them.
-- The greatest key of a job waited for, where the release pass's sweep ends: ids are mostly
-- UUIDv7, so new jobs waited for come after it and would otherwise keep the sweep going.
-- name: DependencySweepEnd :one
SELECT coalesce((
    SELECT d.depends_on_id FROM /* TEMPLATE: schema */job_dependency AS d
    ORDER BY d.depends_on_id DESC LIMIT 1
), '00000000-0000-0000-0000-000000000000')::uuid;

-- name: FinishedDependenciesOfQueue :many
SELECT DISTINCT d.depends_on_id::uuid
FROM /* TEMPLATE: schema */job_dependency AS d
JOIN /* TEMPLATE: schema */job AS p ON p.id = d.depends_on_id
WHERE p.queue = @queue AND p.state IN ('completed', 'failed', 'cancelled');

-- name: LeaseOutcome :one
SELECT queue, attempt, outcome
FROM /* TEMPLATE: schema */job
WHERE id = @id;

-- name: CancelJob :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
prior AS (
    SELECT p.id, p.state, p.attempt, p.attempted_at, p.attempted_by, coalesce(q.history, false) AS history
    FROM /* TEMPLATE: schema */job AS p
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = p.queue
    WHERE p.id = @id AND p.state IN ('pending', 'scheduled', 'available', 'running')
    FOR UPDATE OF p
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT p.id, p.attempt, p.attempted_at, c.now, 'cancelled', p.attempted_by, NULL::jsonb
    FROM prior AS p
    CROSS JOIN clock AS c
    WHERE p.history AND p.state = 'running'
    ON CONFLICT DO NOTHING
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'cancelled',
    finished_at = c.now,
    lease_expires_at = NULL,
    waiting = 0
FROM clock AS c, prior AS p
WHERE j.id = p.id AND j.id = @id AND j.state IN ('pending', 'scheduled', 'available', 'running')
RETURNING j.*;

-- name: CompleteJobByID :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
prior AS (
    SELECT p.id, p.state, p.attempt, p.attempted_at, p.attempted_by, coalesce(q.history, false) AS history
    FROM /* TEMPLATE: schema */job AS p
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = p.queue
    WHERE p.id = @id AND p.state IN ('pending', 'scheduled', 'available', 'running')
    FOR UPDATE OF p
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT p.id, p.attempt, p.attempted_at, c.now, 'completed', p.attempted_by, NULL::jsonb
    FROM prior AS p
    CROSS JOIN clock AS c
    WHERE p.history AND p.state = 'running'
    ON CONFLICT DO NOTHING
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'completed',
    finished_at = c.now,
    lease_expires_at = NULL,
    waiting = 0,
    output = sqlc.narg('output')::jsonb
FROM clock AS c, prior AS p
WHERE j.id = p.id AND j.id = @id AND j.state IN ('pending', 'scheduled', 'available', 'running')
RETURNING j.*;

-- name: RetryJob :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'available',
    run_at = c.now,
    finished_at = NULL,
    max_attempts = CASE
        WHEN j.failures >= coalesce(j.max_attempts, q.max_attempts) THEN j.failures + 1
        ELSE j.max_attempts
    END
FROM /* TEMPLATE: schema */queue AS q, clock AS c
WHERE j.id = @id AND j.state IN ('failed', 'cancelled') AND q.name = j.queue
RETURNING j.*;

-- Cancels those of the jobs in one of the states as CancelJob does, locking them in id order
-- so that two bulk cancels cannot deadlock, and returns the ones it cancelled.
-- name: CancelJobs :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
prior AS (
    SELECT p.id, p.state, p.attempt, p.attempted_at, p.attempted_by, coalesce(q.history, false) AS history
    FROM /* TEMPLATE: schema */job AS p
    -- Left, as a job can outlive its queue, and must still settle.
    LEFT JOIN /* TEMPLATE: schema */queue AS q ON q.name = p.queue
    WHERE p.id = ANY(@id::uuid[])
        AND p.state::text = ANY(@states::text[])
        AND p.state IN ('pending', 'scheduled', 'available', 'running')
    ORDER BY p.id
    FOR UPDATE OF p
),
recorded AS (
    INSERT INTO /* TEMPLATE: schema */job_attempt (job_id, attempt, started_at, ended_at, outcome, worker, error)
    SELECT p.id, p.attempt, p.attempted_at, c.now, 'cancelled', p.attempted_by, NULL::jsonb
    FROM prior AS p
    CROSS JOIN clock AS c
    WHERE p.history AND p.state = 'running'
    ON CONFLICT DO NOTHING
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'cancelled',
    finished_at = c.now,
    lease_expires_at = NULL,
    waiting = 0
FROM clock AS c, prior AS p
WHERE j.id = p.id AND j.id = ANY(@id::uuid[]) AND j.state IN ('pending', 'scheduled', 'available', 'running')
RETURNING j.id;

-- Retries those of the jobs in one of the states as RetryJob does, and returns the ones it
-- retried. It fails whole if one would take a key that another job holds.
-- name: RetryJobs :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
UPDATE /* TEMPLATE: schema */job AS j
SET
    state = 'available',
    run_at = c.now,
    finished_at = NULL,
    max_attempts = CASE
        WHEN j.failures >= coalesce(j.max_attempts, q.max_attempts) THEN j.failures + 1
        ELSE j.max_attempts
    END
FROM /* TEMPLATE: schema */queue AS q, clock AS c
WHERE j.id = ANY(@id::uuid[])
    AND j.state::text = ANY(@states::text[])
    AND j.state IN ('failed', 'cancelled')
    AND q.name = j.queue
RETURNING j.id;

-- name: SetJobPriority :one
UPDATE /* TEMPLATE: schema */job AS j
SET priority = @priority::integer
WHERE j.id = @id AND j.state IN ('pending', 'scheduled', 'available', 'running')
RETURNING j.*;

-- name: JobAttempts :many
SELECT
    a.job_id, a.attempt, a.started_at, a.ended_at, a.outcome, a.worker, a.error,
    coalesce((
        SELECT string_agg(l.log, '' ORDER BY l.seq)
        FROM /* TEMPLATE: schema */job_log AS l
        WHERE l.job_id = a.job_id AND l.attempt = a.attempt
    ), '')::text AS log
FROM /* TEMPLATE: schema */job_attempt AS a
WHERE a.job_id = @job_id
ORDER BY a.attempt;

-- name: AttemptLog :one
SELECT coalesce(string_agg(l.log, '' ORDER BY l.seq), '')::text AS log
FROM /* TEMPLATE: schema */job_log AS l
WHERE l.job_id = @job_id AND l.attempt = @attempt;

-- name: GetJob :one
SELECT *
FROM /* TEMPLATE: schema */job
WHERE id = @id;

-- The predicate repeats job_unique's, which lets the planner use that index.
-- name: JobsByKey :many
SELECT *
FROM /* TEMPLATE: schema */job
WHERE queue = @queue
    AND key = @key::text
    AND CASE unique_scope
        WHEN 'queued' THEN attempt = 0 AND state IN ('scheduled', 'available')
        WHEN 'unfinished' THEN state IN ('scheduled', 'available', 'running')
        WHEN 'period' THEN state <> 'cancelled'
    END
ORDER BY id;

-- Ready jobs in fetch order. A page resumes after (priority, run_at, id): first the rest of
-- that priority, then lower priorities, so each branch is one range of job_available.
-- name: ListAvailable :many
(
    SELECT a.*
    FROM /* TEMPLATE: schema */job AS a
    WHERE a.queue = @queue::text
        AND a.state = 'available'
        AND a.priority = @after_priority::integer
        AND (a.run_at, a.id) > (@after_run_at::timestamptz, @after_id::uuid)
    ORDER BY a.run_at, a.id
    LIMIT @max::integer
)
UNION ALL
(
    SELECT b.*
    FROM /* TEMPLATE: schema */job AS b
    WHERE b.queue = @queue::text AND b.state = 'available' AND b.priority < @after_priority::integer
    ORDER BY b.priority DESC, b.run_at, b.id
    LIMIT @max::integer
)
ORDER BY priority DESC, run_at, id
LIMIT @max::integer;

-- job_scheduled holds every queue's deferred jobs, so this reads past other queues' rows.
-- name: ListScheduled :many
SELECT *
FROM /* TEMPLATE: schema */job
WHERE state = 'scheduled'
    AND queue = @queue
    AND (run_at, id) > (@after_run_at::timestamptz, @after_id::uuid)
ORDER BY run_at, id
LIMIT @max;

-- name: ListPending :many
SELECT *
FROM /* TEMPLATE: schema */job
WHERE queue = @queue AND state = 'pending' AND id > @after_id
ORDER BY id
LIMIT @max;

-- name: ListRunning :many
SELECT *
FROM /* TEMPLATE: schema */job
WHERE queue = @queue AND state = 'running' AND id > @after_id
ORDER BY id
LIMIT @max;

-- name: ListFinished :many
SELECT *
FROM /* TEMPLATE: schema */job
WHERE queue = @queue
    AND state = @state
    AND state IN ('completed', 'failed', 'cancelled')
    AND (finished_at, id) > (@after_finished_at::timestamptz, @after_id::uuid)
ORDER BY finished_at, id
LIMIT @max;

-- A bulk operation walks the queue's jobs in a state with these, a page at a time in the
-- order its listing above takes, and changes those of each page that match its filter. Each
-- reads what its listing does, but not the jobs' payloads.
-- name: WalkAvailable :many
(
    SELECT a.id, a.key, a.tags, a.created_at, a.priority, a.run_at, a.finished_at
    FROM /* TEMPLATE: schema */job AS a
    WHERE a.queue = @queue::text
        AND a.state = 'available'
        AND a.priority = @after_priority::integer
        AND (a.run_at, a.id) > (@after_run_at::timestamptz, @after_id::uuid)
    ORDER BY a.run_at, a.id
    LIMIT @max::integer
)
UNION ALL
(
    SELECT b.id, b.key, b.tags, b.created_at, b.priority, b.run_at, b.finished_at
    FROM /* TEMPLATE: schema */job AS b
    WHERE b.queue = @queue::text AND b.state = 'available' AND b.priority < @after_priority::integer
    ORDER BY b.priority DESC, b.run_at, b.id
    LIMIT @max::integer
)
ORDER BY priority DESC, run_at, id
LIMIT @max::integer;

-- name: WalkScheduled :many
SELECT j.id, j.key, j.tags, j.created_at, j.priority, j.run_at, j.finished_at
FROM /* TEMPLATE: schema */job AS j
WHERE j.state = 'scheduled'
    AND j.queue = @queue
    AND (j.run_at, j.id) > (@after_run_at::timestamptz, @after_id::uuid)
ORDER BY j.run_at, j.id
LIMIT @max;

-- name: WalkPending :many
SELECT j.id, j.key, j.tags, j.created_at, j.priority, j.run_at, j.finished_at
FROM /* TEMPLATE: schema */job AS j
WHERE j.queue = @queue AND j.state = 'pending' AND j.id > @after_id
ORDER BY j.id
LIMIT @max;

-- name: WalkRunning :many
SELECT j.id, j.key, j.tags, j.created_at, j.priority, j.run_at, j.finished_at
FROM /* TEMPLATE: schema */job AS j
WHERE j.queue = @queue AND j.state = 'running' AND j.id > @after_id
ORDER BY j.id
LIMIT @max;

-- Stops at @until, so that a job that finishes again while the walk goes on, as a retried
-- one can, is not met twice.
-- name: WalkFinished :many
SELECT j.id, j.key, j.tags, j.created_at, j.priority, j.run_at, j.finished_at
FROM /* TEMPLATE: schema */job AS j
WHERE j.queue = @queue
    AND j.state = @state
    AND j.state IN ('completed', 'failed', 'cancelled')
    AND (j.finished_at, j.id) > (@after_finished_at::timestamptz, @after_id::uuid)
    AND j.finished_at <= @until::timestamptz
ORDER BY j.finished_at, j.id
LIMIT @max;

-- name: DatabaseNow :one
SELECT statement_timestamp()::timestamptz AS now;

-- name: Depth :one
SELECT
    EXISTS (SELECT 1 FROM /* TEMPLATE: schema */queue WHERE name = @queue)::boolean AS queue_exists,
    (
        SELECT count(*)
        FROM (
            SELECT 1
            FROM /* TEMPLATE: schema */job
            WHERE queue = @queue AND state = 'available'
            LIMIT @cap
        ) AS a
    )::integer AS available,
    (
        SELECT count(*)
        FROM (
            SELECT 1
            FROM /* TEMPLATE: schema */job
            WHERE queue = @queue AND state = 'running'
            LIMIT @cap
        ) AS r
    )::integer AS running;

-- name: ExpiredLeases :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT j.id, j.queue, j.attempt, (j.deadline_at IS NOT NULL AND j.deadline_at <= c.now)::boolean AS timed_out
FROM /* TEMPLATE: schema */job AS j
CROSS JOIN clock AS c
WHERE j.state = 'running' AND j.lease_expires_at <= c.now
LIMIT @max
FOR UPDATE OF j SKIP LOCKED;

-- name: PromoteJobs :execrows
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
due AS (
    SELECT d.id
    FROM /* TEMPLATE: schema */job AS d
    CROSS JOIN clock AS c
    WHERE d.state = 'scheduled' AND d.run_at <= c.now
    ORDER BY d.run_at, d.id
    LIMIT @max
    FOR UPDATE OF d SKIP LOCKED
)
UPDATE /* TEMPLATE: schema */job AS j
SET state = 'available'
FROM due
WHERE j.id = due.id;

-- name: DeleteFinished :execrows
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
),
doomed AS (
    SELECT f.id
    FROM /* TEMPLATE: schema */queue AS q
    CROSS JOIN clock AS c
    CROSS JOIN LATERAL (
        SELECT d.id
        FROM /* TEMPLATE: schema */job AS d
        WHERE d.queue = q.name
            AND d.state IN ('completed', 'failed', 'cancelled')
            AND d.finished_at <= c.now - q.retention
            -- Kept until the jobs waiting for it are released, which needs its outcome.
            AND NOT EXISTS (SELECT FROM /* TEMPLATE: schema */job_dependency AS e WHERE e.depends_on_id = d.id)
        LIMIT @max
        FOR UPDATE OF d SKIP LOCKED
    ) AS f
    WHERE q.retention IS NOT NULL
    LIMIT @max
)
DELETE FROM /* TEMPLATE: schema */job
WHERE id IN (SELECT id FROM doomed);
