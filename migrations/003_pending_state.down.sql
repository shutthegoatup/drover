-- Postgres cannot drop an enum value, so 'pending' stays; no job is in it once step 4 is
-- undone, and the up step adds it only if it is missing.
SELECT 1;
