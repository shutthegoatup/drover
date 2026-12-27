-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue ADD COLUMN history boolean NOT NULL DEFAULT false;

-- One row for each ended attempt of a job in a queue with history. The cascade deletes them
-- with their job whichever release deletes it, including those that predate this table.
CREATE TABLE "drover".job_attempt (
    job_id uuid NOT NULL REFERENCES "drover".job (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    started_at timestamptz NOT NULL,
    ended_at timestamptz NOT NULL,
    outcome "drover".attempt_outcome NOT NULL,
    worker text,
    error jsonb,
    PRIMARY KEY (job_id, attempt)
);

INSERT INTO "drover".migration (version) VALUES (8);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP TABLE "drover".job_attempt;

ALTER TABLE "drover".queue DROP COLUMN history;

DELETE FROM "drover".migration WHERE version = 8;
-- +goose StatementEnd
