-- depends_on records what the job was sent to wait for; waiting counts those that have not
-- finished yet. Neither is indexed, so releasing a job does not cost an index update.
ALTER TABLE /* TEMPLATE: schema */job
    ADD COLUMN depends_on uuid[],
    ADD COLUMN waiting integer NOT NULL DEFAULT 0;

-- One row for each job a pending job still waits for, deleted once that job finishes.
-- Required says the waiting job needs it to complete, not merely to finish.
CREATE TABLE /* TEMPLATE: schema */job_dependency (
    depends_on_id uuid NOT NULL,
    job_id uuid NOT NULL,
    required boolean NOT NULL,
    PRIMARY KEY (depends_on_id, job_id)
);

CREATE INDEX job_pending ON /* TEMPLATE: schema */job (queue, id)
WHERE state = 'pending';
