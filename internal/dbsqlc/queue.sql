-- name: DeclareQueue :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */queue AS q (
    name, max_attempts, retry_delay, retry_backoff, retry_delay_max, lease, time_limit, retention,
    dead_letter, max_running, max_running_per_group, rate_limit, rate_period, history,
    created_at, updated_at
)
SELECT
    @name::text,
    @max_attempts::integer,
    @retry_delay::interval,
    @retry_backoff::boolean,
    sqlc.narg('retry_delay_max')::interval,
    @lease::interval,
    sqlc.narg('time_limit')::interval,
    sqlc.narg('retention')::interval,
    sqlc.narg('dead_letter')::text,
    sqlc.narg('max_running')::integer,
    sqlc.narg('max_running_per_group')::integer,
    sqlc.narg('rate_limit')::integer,
    sqlc.narg('rate_period')::interval,
    @history::boolean,
    c.now,
    c.now
FROM clock AS c
ON CONFLICT (name) DO UPDATE SET
    max_attempts = excluded.max_attempts,
    retry_delay = excluded.retry_delay,
    retry_backoff = excluded.retry_backoff,
    retry_delay_max = excluded.retry_delay_max,
    lease = excluded.lease,
    time_limit = excluded.time_limit,
    retention = excluded.retention,
    dead_letter = excluded.dead_letter,
    max_running = excluded.max_running,
    max_running_per_group = excluded.max_running_per_group,
    rate_limit = excluded.rate_limit,
    rate_period = excluded.rate_period,
    history = excluded.history,
    updated_at = excluded.updated_at
WHERE (
    q.max_attempts, q.retry_delay, q.retry_backoff, q.retry_delay_max, q.lease, q.time_limit,
    q.retention, q.dead_letter, q.max_running, q.max_running_per_group, q.rate_limit,
    q.rate_period, q.history
) IS DISTINCT FROM (
    excluded.max_attempts, excluded.retry_delay, excluded.retry_backoff, excluded.retry_delay_max,
    excluded.lease, excluded.time_limit, excluded.retention, excluded.dead_letter,
    excluded.max_running, excluded.max_running_per_group, excluded.rate_limit,
    excluded.rate_period, excluded.history
);

-- name: GetQueue :one
SELECT *
FROM /* TEMPLATE: schema */queue
WHERE name = @name;

-- name: ListQueues :many
SELECT *
FROM /* TEMPLATE: schema */queue
WHERE name > @after
ORDER BY name
LIMIT @max;

-- Keeps the time of the first pause, so pausing again changes nothing.
-- name: PauseQueue :execrows
UPDATE /* TEMPLATE: schema */queue
SET paused_at = coalesce(paused_at, sqlc.narg('now')::timestamptz, statement_timestamp())
WHERE name = @name;

-- name: ResumeQueue :execrows
UPDATE /* TEMPLATE: schema */queue
SET paused_at = NULL
WHERE name = @name;

-- name: DeleteQueue :execrows
DELETE FROM /* TEMPLATE: schema */queue
WHERE name = @name;

-- Returns the unfinished jobs it deleted, whose dependents are then released.
-- name: DeleteQueueJobs :many
WITH deleted AS (
    DELETE FROM /* TEMPLATE: schema */job
    WHERE queue = @queue
    RETURNING id, state
)
SELECT d.id
FROM deleted AS d
WHERE d.state NOT IN ('completed', 'failed', 'cancelled');
