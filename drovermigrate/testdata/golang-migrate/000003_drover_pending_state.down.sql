SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Postgres cannot drop an enum value, so 'pending' stays; no job is in it once step 4 is
-- undone, and the up step adds it only if it is missing.
SELECT 1;

DELETE FROM "drover".migration WHERE version = 3;
