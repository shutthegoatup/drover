SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP TABLE "drover".job_attempt;

ALTER TABLE "drover".queue DROP COLUMN history;

DELETE FROM "drover".migration WHERE version = 8;
