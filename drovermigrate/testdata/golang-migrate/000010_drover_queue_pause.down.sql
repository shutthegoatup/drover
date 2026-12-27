SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue DROP COLUMN paused_at;

DELETE FROM "drover".migration WHERE version = 10;
