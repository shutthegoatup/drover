-- A job waiting for the jobs it depends on. Alone in its step: a transaction cannot use an
-- enum value that it added itself. IF NOT EXISTS because the down step leaves the value.
ALTER TYPE /* TEMPLATE: schema */job_state ADD VALUE IF NOT EXISTS 'pending' BEFORE 'scheduled';
