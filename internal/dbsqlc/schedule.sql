-- A schedule keeps its next run unless its cron or time zone changes; then the supervisor
-- computes it again.
-- name: PutSchedule :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */schedule AS s (
    name, queue, cron, time_zone, priority, data, run_on_start, max_attempts,
    unique_while_unfinished, tags, group_key, created_at, updated_at
)
SELECT
    @name::text,
    @queue::text,
    @cron::text,
    @time_zone::text,
    @priority::integer,
    @data::jsonb,
    @run_on_start::boolean,
    sqlc.narg('max_attempts')::integer,
    @unique_while_unfinished::boolean,
    sqlc.narg('tags')::text[],
    @group_key::text,
    c.now,
    c.now
FROM clock AS c
ON CONFLICT (name) DO UPDATE SET
    queue = excluded.queue,
    cron = excluded.cron,
    time_zone = excluded.time_zone,
    priority = excluded.priority,
    data = excluded.data,
    run_on_start = excluded.run_on_start,
    max_attempts = excluded.max_attempts,
    unique_while_unfinished = excluded.unique_while_unfinished,
    tags = excluded.tags,
    group_key = excluded.group_key,
    next_run_at = CASE
        WHEN s.cron = excluded.cron AND s.time_zone = excluded.time_zone THEN s.next_run_at
    END,
    updated_at = excluded.updated_at
WHERE (
    s.queue, s.cron, s.time_zone, s.priority, s.data, s.run_on_start, s.max_attempts,
    s.unique_while_unfinished, s.tags, s.group_key
) IS DISTINCT FROM (
    excluded.queue, excluded.cron, excluded.time_zone, excluded.priority, excluded.data,
    excluded.run_on_start, excluded.max_attempts, excluded.unique_while_unfinished, excluded.tags,
    excluded.group_key
);

-- name: DeleteSchedule :execrows
DELETE FROM /* TEMPLATE: schema */schedule
WHERE name = @name;

-- name: ListSchedules :many
SELECT *
FROM /* TEMPLATE: schema */schedule
ORDER BY name;

-- name: AnyScheduleDue :one
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT EXISTS (
    SELECT 1
    FROM /* TEMPLATE: schema */schedule AS s
    CROSS JOIN clock AS c
    WHERE s.next_run_at IS NULL OR s.next_run_at <= c.now
)::boolean;

-- name: LockDueSchedules :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT
    s.name, s.queue, s.cron, s.time_zone, s.priority, s.data, s.next_run_at, s.run_on_start,
    s.max_attempts, s.unique_while_unfinished, s.tags, s.group_key, c.now::timestamptz AS now
FROM /* TEMPLATE: schema */schedule AS s
CROSS JOIN clock AS c
WHERE s.next_run_at IS NULL OR s.next_run_at <= c.now
ORDER BY s.next_run_at NULLS FIRST, s.name
LIMIT @max
FOR UPDATE OF s SKIP LOCKED;

-- name: SetScheduleNextRuns :exec
WITH input AS (
    SELECT
        unnest(@name::text[]) AS name,
        unnest(@next_run_at::timestamptz[]) AS next_run_at
)
UPDATE /* TEMPLATE: schema */schedule AS s
SET next_run_at = i.next_run_at
FROM input AS i
WHERE s.name = i.name;
