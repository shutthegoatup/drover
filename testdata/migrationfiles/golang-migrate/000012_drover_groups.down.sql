SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".queue DROP COLUMN max_running_per_group;
ALTER TABLE "drover".schedule DROP COLUMN group_key;
ALTER TABLE "drover".job DROP COLUMN group_key;

DELETE FROM "drover".migration WHERE version = 12;
