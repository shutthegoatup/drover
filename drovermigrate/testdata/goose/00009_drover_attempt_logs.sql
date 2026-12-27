-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- What the handler logged in each attempt of a job in a queue with history, in chunks sent
-- with its heartbeats. A chunk resent after a lost reply has the same seq and is kept once.
CREATE TABLE "drover".job_log (
    job_id uuid NOT NULL REFERENCES "drover".job (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    seq integer NOT NULL,
    at timestamptz NOT NULL,
    log text NOT NULL,
    PRIMARY KEY (job_id, attempt, seq)
);

INSERT INTO "drover".migration (version) VALUES (9);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

DROP TABLE "drover".job_log;

DELETE FROM "drover".migration WHERE version = 9;
-- +goose StatementEnd
