-- name: MarkPasses :exec
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
INSERT INTO /* TEMPLATE: schema */supervisor (pass, ran_at)
SELECT p.pass, c.now
FROM unnest(@pass::text[]) AS p (pass)
CROSS JOIN clock AS c
ON CONFLICT (pass) DO UPDATE SET ran_at = excluded.ran_at;

-- name: Passes :many
WITH clock AS (
    SELECT coalesce(sqlc.narg('now')::timestamptz, statement_timestamp()) AS now
)
SELECT s.pass, s.ran_at, (c.now - s.ran_at)::interval AS age
FROM /* TEMPLATE: schema */supervisor AS s
CROSS JOIN clock AS c
ORDER BY s.pass;
