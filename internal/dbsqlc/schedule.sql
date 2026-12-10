-- A schedule keeps its next run unless its cron or time zone changes; then the supervisor
-- computes it again.
-- name: PutSchedule :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */schedule AS s (
    name, queue, cron, time_zone, priority, data, created_at, updated_at
)
SELECT
    @name::text,
    @queue::text,
    @cron::text,
    @time_zone::text,
    @priority::integer,
    @data::jsonb,
    c.now,
    c.now
FROM clock AS c
ON CONFLICT (name) DO UPDATE SET
    queue = excluded.queue,
    cron = excluded.cron,
    time_zone = excluded.time_zone,
    priority = excluded.priority,
    data = excluded.data,
    next_run_at = CASE
        WHEN s.cron = excluded.cron AND s.time_zone = excluded.time_zone THEN s.next_run_at
    END,
    updated_at = excluded.updated_at
WHERE (s.queue, s.cron, s.time_zone, s.priority, s.data)
    IS DISTINCT FROM (excluded.queue, excluded.cron, excluded.time_zone, excluded.priority, excluded.data);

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
SELECT s.name, s.queue, s.cron, s.time_zone, s.priority, s.data, s.next_run_at, c.now::timestamptz AS now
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
