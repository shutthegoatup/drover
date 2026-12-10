SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".job DROP COLUMN attempted_by;

DELETE FROM "drover".migration WHERE version = 7;
