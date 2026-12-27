SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Changes nothing, as its up migration does.

DELETE FROM "drover".migration WHERE version = 15;
