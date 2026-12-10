ALTER TABLE /* TEMPLATE: schema */queue ADD COLUMN history boolean NOT NULL DEFAULT false;

-- One row for each ended attempt of a job in a queue with history. The cascade deletes them
-- with their job whichever release deletes it, including those that predate this table.
CREATE TABLE /* TEMPLATE: schema */job_attempt (
    job_id uuid NOT NULL REFERENCES /* TEMPLATE: schema */job (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    started_at timestamptz NOT NULL,
    ended_at timestamptz NOT NULL,
    outcome /* TEMPLATE: schema */attempt_outcome NOT NULL,
    worker text,
    error jsonb,
    PRIMARY KEY (job_id, attempt)
);
