SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- drover:requires 15
-- Drops the tags columns, which no drover since schema version 15 reads or writes. Those
-- before it do, so they refuse this schema.
ALTER TABLE "drover".job DROP COLUMN tags;
ALTER TABLE "drover".schedule DROP COLUMN tags;

INSERT INTO "drover".migration (version, requires) VALUES (16, 15);
