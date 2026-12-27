SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Jobs still waiting are cancelled: without the table of what they wait for, nothing could
-- release them, and making them ready would run them before the jobs they need.
UPDATE "drover".job
SET
    state = 'cancelled',
    finished_at = now(),
    error = jsonb_build_object('message', 'cancelled while waiting: dependencies were migrated away')
WHERE state = 'pending';

DROP INDEX "drover".job_pending;
DROP TABLE "drover".job_dependency;
ALTER TABLE "drover".job DROP COLUMN depends_on, DROP COLUMN waiting;

DELETE FROM "drover".migration WHERE version = 4;
