SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- When the queue was paused, or NULL while it runs. A paused queue's jobs are not claimed.
ALTER TABLE "drover".queue ADD COLUMN paused_at timestamptz;

INSERT INTO "drover".migration (version) VALUES (10);

---- create above / drop below ----

SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue DROP COLUMN paused_at;

DELETE FROM "drover".migration WHERE version = 10;
