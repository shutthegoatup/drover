-- Jobs still waiting are cancelled: without the table of what they wait for, nothing could
-- release them, and making them ready would run them before the jobs they need.
UPDATE /* TEMPLATE: schema */job
SET
    state = 'cancelled',
    finished_at = now(),
    error = jsonb_build_object('message', 'cancelled while waiting: dependencies were migrated away')
WHERE state = 'pending';

DROP INDEX /* TEMPLATE: schema */job_pending;
DROP TABLE /* TEMPLATE: schema */job_dependency;
ALTER TABLE /* TEMPLATE: schema */job DROP COLUMN depends_on, DROP COLUMN waiting;
