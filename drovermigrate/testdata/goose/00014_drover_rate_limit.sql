-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- At most rate_limit of the queue's jobs start in any rate_period. rate_ends and rate_counts
-- record the recent starts, in slots a sixtieth of the period wide: rate_counts[i] started
-- before rate_ends[i]. Claims update them under the queue's row lock, and drop the slots
-- that ended a period ago.
ALTER TABLE "drover".queue
    ADD COLUMN rate_limit integer CHECK (rate_limit > 0),
    ADD COLUMN rate_period interval CHECK (rate_period > '0'),
    ADD COLUMN rate_ends timestamptz[] NOT NULL DEFAULT '{}',
    ADD COLUMN rate_counts integer[] NOT NULL DEFAULT '{}',
    ADD CONSTRAINT queue_rate_check CHECK ((rate_limit IS NULL) = (rate_period IS NULL));

INSERT INTO "drover".migration (version) VALUES (14);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue
    DROP COLUMN rate_counts,
    DROP COLUMN rate_ends,
    DROP COLUMN rate_period,
    DROP COLUMN rate_limit;

DELETE FROM "drover".migration WHERE version = 14;
-- +goose StatementEnd
