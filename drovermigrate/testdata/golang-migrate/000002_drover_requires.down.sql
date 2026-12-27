SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".migration DROP COLUMN requires;

DELETE FROM "drover".migration WHERE version = 2;
