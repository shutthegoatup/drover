-- What the handler logged in each attempt of a job in a queue with history, in chunks sent
-- with its heartbeats. A chunk resent after a lost reply has the same seq and is kept once.
CREATE TABLE /* TEMPLATE: schema */job_log (
    job_id uuid NOT NULL REFERENCES /* TEMPLATE: schema */job (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    seq integer NOT NULL,
    at timestamptz NOT NULL,
    log text NOT NULL,
    PRIMARY KEY (job_id, attempt, seq)
);
