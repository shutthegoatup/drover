SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- The worker that claimed the latest attempt, as it named itself.
ALTER TABLE "drover".job ADD COLUMN attempted_by text;

INSERT INTO "drover".migration (version) VALUES (7);
