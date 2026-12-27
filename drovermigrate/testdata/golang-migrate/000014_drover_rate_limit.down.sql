SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue
    DROP COLUMN rate_counts,
    DROP COLUMN rate_ends,
    DROP COLUMN rate_period,
    DROP COLUMN rate_limit;

DELETE FROM "drover".migration WHERE version = 14;
