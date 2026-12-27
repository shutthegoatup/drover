-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- depends_on records what the job was sent to wait for; waiting counts those that have not
-- finished yet. Neither is indexed, so releasing a job does not cost an index update.
ALTER TABLE "drover".job
    ADD COLUMN depends_on uuid[],
    ADD COLUMN waiting integer NOT NULL DEFAULT 0;

-- One row for each job a pending job still waits for, deleted once that job finishes.
-- Required says the waiting job needs it to complete, not merely to finish.
CREATE TABLE "drover".job_dependency (
    depends_on_id uuid NOT NULL,
    job_id uuid NOT NULL,
    required boolean NOT NULL,
    PRIMARY KEY (depends_on_id, job_id)
);

-- Building it reads the whole job table, and writes to the table wait meanwhile. To avoid
-- that on a large table, run MigrateTo(3), then this statement with CREATE INDEX
-- CONCURRENTLY, then Migrate: this step keeps the index. If the concurrent build fails, it
-- leaves an invalid index (pg_index.indisvalid is false) to drop before trying again.
CREATE INDEX IF NOT EXISTS job_pending ON "drover".job (queue, id)
WHERE state = 'pending';

INSERT INTO "drover".migration (version) VALUES (4);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Jobs still waiting are cancelled: without the table of what they wait for, nothing could
-- release them, and making them ready would run them before the jobs they need.
UPDATE "drover".job
SET
    state = 'cancelled',
    finished_at = now(),
    error = jsonb_build_object('message', 'cancelled while waiting: dependencies were migrated away')
WHERE state = 'pending';

DROP INDEX "drover".job_pending;
DROP TABLE "drover".job_dependency;
ALTER TABLE "drover".job DROP COLUMN depends_on, DROP COLUMN waiting;

DELETE FROM "drover".migration WHERE version = 4;
-- +goose StatementEnd
