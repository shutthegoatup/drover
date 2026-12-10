SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP TABLE "drover".job_log;

DELETE FROM "drover".migration WHERE version = 9;
