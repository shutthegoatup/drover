SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- A job waiting for the jobs it depends on. Alone in its step: a transaction cannot use an
-- enum value that it added itself. IF NOT EXISTS because the down step leaves the value.
ALTER TYPE "drover".job_state ADD VALUE IF NOT EXISTS 'pending' BEFORE 'scheduled';

INSERT INTO "drover".migration (version) VALUES (3);
