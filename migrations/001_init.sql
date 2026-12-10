CREATE TYPE /* TEMPLATE: schema */job_state AS ENUM (
    'scheduled',
    'available',
    'running',
    'completed',
    'failed',
    'cancelled'
);

CREATE TYPE /* TEMPLATE: schema */unique_scope AS ENUM ('queued', 'unfinished', 'period');

-- How the latest attempt ended, so that a repeated settle can tell its own outcome apart.
CREATE TYPE /* TEMPLATE: schema */attempt_outcome AS ENUM (
    'completed',
    'failed',
    'expired',
    'released',
    'cancelled'
);

CREATE TABLE /* TEMPLATE: schema */queue (
    name text PRIMARY KEY,
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    retry_delay interval NOT NULL CHECK (retry_delay >= '0'),
    retry_backoff boolean NOT NULL,
    retry_delay_max interval CHECK (retry_delay_max > '0'),
    lease interval NOT NULL CHECK (lease > '0'),
    time_limit interval CHECK (time_limit > '0'),
    retention interval CHECK (retention >= '0'),
    dead_letter text REFERENCES /* TEMPLATE: schema */queue (name) CHECK (dead_letter <> name),
    max_running integer CHECK (max_running > 0),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

-- Columns that a heartbeat writes (lease_expires_at, progress) are in no index, so
-- heartbeats are HOT updates; fillfactor leaves the room they need on each page.
CREATE TABLE /* TEMPLATE: schema */job (
    id uuid PRIMARY KEY,
    run_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    attempted_at timestamptz,
    deadline_at timestamptz,
    lease_expires_at timestamptz,
    finished_at timestamptz,
    unique_slot timestamptz,
    origin_id uuid,
    priority integer NOT NULL,
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    failures integer NOT NULL DEFAULT 0 CHECK (failures >= 0),
    max_attempts integer CHECK (max_attempts > 0),
    state /* TEMPLATE: schema */job_state NOT NULL,
    outcome /* TEMPLATE: schema */attempt_outcome,
    unique_scope /* TEMPLATE: schema */unique_scope,
    queue text NOT NULL,
    key text,
    origin_queue text,
    data jsonb NOT NULL,
    progress jsonb,
    output jsonb,
    error jsonb,
    origin_error jsonb,
    trace jsonb,
    CHECK ((key IS NULL) = (unique_scope IS NULL)),
    CHECK ((unique_slot IS NULL) = (unique_scope IS DISTINCT FROM 'period')),
    CHECK ((state = 'running') = (lease_expires_at IS NOT NULL)),
    CHECK (state <> 'running' OR outcome IS NULL),
    CHECK ((state IN ('completed', 'failed', 'cancelled')) = (finished_at IS NOT NULL))
) WITH (fillfactor = 90);

CREATE INDEX job_available ON /* TEMPLATE: schema */job (queue, priority DESC, run_at, id)
WHERE state = 'available';

CREATE INDEX job_scheduled ON /* TEMPLATE: schema */job (run_at, id)
WHERE state = 'scheduled';

CREATE INDEX job_running ON /* TEMPLATE: schema */job (queue, id)
WHERE state = 'running';

CREATE INDEX job_finished ON /* TEMPLATE: schema */job (queue, state, finished_at, id)
WHERE state IN ('completed', 'failed', 'cancelled');

CREATE UNIQUE INDEX job_unique ON /* TEMPLATE: schema */job (queue, key, unique_slot) NULLS NOT DISTINCT
WHERE CASE unique_scope
    WHEN 'queued' THEN attempt = 0 AND state IN ('scheduled', 'available')
    WHEN 'unfinished' THEN state IN ('scheduled', 'available', 'running')
    WHEN 'period' THEN state <> 'cancelled'
END;

CREATE TABLE /* TEMPLATE: schema */schedule (
    name text PRIMARY KEY,
    queue text NOT NULL,
    cron text NOT NULL,
    time_zone text NOT NULL,
    priority integer NOT NULL,
    data jsonb NOT NULL,
    next_run_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE INDEX schedule_next_run_at ON /* TEMPLATE: schema */schedule (next_run_at);

CREATE TABLE /* TEMPLATE: schema */supervisor (
    pass text PRIMARY KEY,
    ran_at timestamptz NOT NULL
);
