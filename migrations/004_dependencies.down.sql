-- Jobs still waiting become ready: without the table of what they wait for, nothing would
-- ever release them.
UPDATE /* TEMPLATE: schema */job
SET state = CASE WHEN run_at > now() THEN 'scheduled' ELSE 'available' END::/* TEMPLATE: schema */job_state
WHERE state = 'pending';

DROP INDEX /* TEMPLATE: schema */job_pending;
DROP TABLE /* TEMPLATE: schema */job_dependency;
ALTER TABLE /* TEMPLATE: schema */job DROP COLUMN depends_on, DROP COLUMN waiting;
