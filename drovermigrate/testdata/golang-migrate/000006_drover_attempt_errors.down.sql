SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".job
    DROP COLUMN errors,
    DROP COLUMN origin_errors;

DELETE FROM "drover".migration WHERE version = 6;
