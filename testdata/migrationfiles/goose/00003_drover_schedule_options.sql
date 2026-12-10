-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".schedule
    ADD COLUMN run_on_start boolean NOT NULL DEFAULT false,
    ADD COLUMN max_attempts integer CHECK (max_attempts > 0),
    ADD COLUMN unique_while_unfinished boolean NOT NULL DEFAULT false;

INSERT INTO "drover".migration (version) VALUES (3);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".schedule
    DROP COLUMN run_on_start,
    DROP COLUMN max_attempts,
    DROP COLUMN unique_while_unfinished;

DELETE FROM "drover".migration WHERE version = 3;
-- +goose StatementEnd
