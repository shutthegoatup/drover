-- Each failed attempt's error, oldest first, as {attempt, at, error}; error keeps the latest.
ALTER TABLE /* TEMPLATE: schema */job
    ADD COLUMN errors jsonb,
    ADD COLUMN origin_errors jsonb;
