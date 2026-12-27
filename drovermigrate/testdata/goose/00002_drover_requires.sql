-- +goose Up
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

-- drover:requires 2
-- Records, for each version, the oldest drover that can run against the schema once it is
-- applied: one that knows at least the version in requires. Migrate refuses a schema whose
-- greatest requires is beyond what it knows. This step itself requires 2, since the
-- releases before it refuse every newer schema.
ALTER TABLE "drover".migration ADD COLUMN requires integer NOT NULL DEFAULT 0;

INSERT INTO "drover".migration (version, requires) VALUES (2, 2);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
SELECT pg_advisory_xact_lock(hashtextextended('drover.migrate.drover', 0));

ALTER TABLE "drover".migration DROP COLUMN requires;

DELETE FROM "drover".migration WHERE version = 2;
-- +goose StatementEnd
