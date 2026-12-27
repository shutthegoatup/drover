-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- The job's tags, in the order sent, or NULL for none. A schedule's are given to its jobs.
ALTER TABLE "drover".job ADD COLUMN tags text[];
ALTER TABLE "drover".schedule ADD COLUMN tags text[];

INSERT INTO "drover".migration (version) VALUES (11);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".schedule DROP COLUMN tags;
ALTER TABLE "drover".job DROP COLUMN tags;

DELETE FROM "drover".migration WHERE version = 11;
-- +goose StatementEnd
