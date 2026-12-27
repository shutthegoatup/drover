-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- The group a job runs in, which the queue's max_running_per_group limits, or '' for none.
-- A schedule's is given to its jobs. Compared byte by byte, so that claims walk groups in
-- the same order whatever the database's collation.
ALTER TABLE "drover".job ADD COLUMN group_key text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE "drover".schedule ADD COLUMN group_key text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE "drover".queue
    ADD COLUMN max_running_per_group integer CHECK (max_running_per_group > 0);

INSERT INTO "drover".migration (version) VALUES (12);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue DROP COLUMN max_running_per_group;
ALTER TABLE "drover".schedule DROP COLUMN group_key;
ALTER TABLE "drover".job DROP COLUMN group_key;

DELETE FROM "drover".migration WHERE version = 12;
-- +goose StatementEnd
