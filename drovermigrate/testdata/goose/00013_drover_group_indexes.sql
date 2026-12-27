-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- A claim in a queue with max_running_per_group steps from group to group along the first,
-- taking each group's next jobs from it, and counts each group's running jobs with the
-- second. Building them reads the whole job table, and writes to it wait meanwhile. To
-- avoid that on a large table, run MigrateTo(12), then these statements with CREATE INDEX
-- CONCURRENTLY, then Migrate: this step keeps the indexes. If a concurrent build fails, it
-- leaves an invalid index (pg_index.indisvalid is false) to drop before trying again.
CREATE INDEX IF NOT EXISTS job_available_group
ON "drover".job (queue, group_key, priority DESC, run_at, id)
WHERE state = 'available';

CREATE INDEX IF NOT EXISTS job_running_group ON "drover".job (queue, group_key)
WHERE state = 'running' AND group_key <> '';

INSERT INTO "drover".migration (version) VALUES (13);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP INDEX "drover".job_running_group;
DROP INDEX "drover".job_available_group;

DELETE FROM "drover".migration WHERE version = 13;
-- +goose StatementEnd
