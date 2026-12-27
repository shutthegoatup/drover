-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Changes nothing: it marks the first schema version whose drover no longer reads or writes
-- the tags columns of job and schedule. A later migration drops them, opening with
-- "-- drover:requires 15", so that the drovers which still read them refuse that schema.

INSERT INTO "drover".migration (version) VALUES (15);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- Changes nothing, as its up migration does.

DELETE FROM "drover".migration WHERE version = 15;
-- +goose StatementEnd
