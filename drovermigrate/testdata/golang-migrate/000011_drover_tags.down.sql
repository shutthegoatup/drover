SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".schedule DROP COLUMN tags;
ALTER TABLE "drover".job DROP COLUMN tags;

DELETE FROM "drover".migration WHERE version = 11;
