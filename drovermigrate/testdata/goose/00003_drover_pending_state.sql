-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- A job waiting for the jobs it depends on. Alone in its step: a transaction cannot use an
-- enum value that it added itself. IF NOT EXISTS because the down step leaves the value.
ALTER TYPE "drover".job_state ADD VALUE IF NOT EXISTS 'pending' BEFORE 'scheduled';

INSERT INTO "drover".migration (version) VALUES (3);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Postgres cannot drop an enum value, so 'pending' stays; no job is in it once step 4 is
-- undone, and the up step adds it only if it is missing.
SELECT 1;

DELETE FROM "drover".migration WHERE version = 3;
-- +goose StatementEnd
