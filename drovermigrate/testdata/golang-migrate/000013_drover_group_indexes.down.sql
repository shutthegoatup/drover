SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP INDEX "drover".job_running_group;
DROP INDEX "drover".job_available_group;

DELETE FROM "drover".migration WHERE version = 13;
