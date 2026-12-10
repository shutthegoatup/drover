-- The table Migrate records versions in. Migrate creates it before the first migration runs
-- (createMigrationTable in migrate.go); it is declared here only so sqlc knows it.
CREATE TABLE /* TEMPLATE: schema */migration (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);
