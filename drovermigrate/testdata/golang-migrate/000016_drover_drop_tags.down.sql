SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".schedule ADD COLUMN tags text[];
ALTER TABLE "drover".job ADD COLUMN tags text[];

DELETE FROM "drover".migration WHERE version = 16;
