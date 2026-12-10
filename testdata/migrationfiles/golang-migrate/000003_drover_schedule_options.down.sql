SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".schedule
    DROP COLUMN run_on_start,
    DROP COLUMN max_attempts,
    DROP COLUMN unique_while_unfinished;

DELETE FROM "drover".migration WHERE version = 3;
