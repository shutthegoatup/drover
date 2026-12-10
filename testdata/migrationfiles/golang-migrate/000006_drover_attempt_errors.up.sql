SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Each failed attempt's error, oldest first, as {attempt, at, error}; error keeps the latest.
ALTER TABLE "drover".job
    ADD COLUMN errors jsonb,
    ADD COLUMN origin_errors jsonb;

INSERT INTO "drover".migration (version) VALUES (6);
