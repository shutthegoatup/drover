SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP TABLE "drover".supervisor;
DROP TABLE "drover".schedule;
DROP TABLE "drover".job;
DROP TABLE "drover".queue;
DROP TYPE "drover".attempt_outcome;
DROP TYPE "drover".unique_scope;
DROP TYPE "drover".job_state;

DELETE FROM "drover".migration WHERE version = 1;
