-- drover:requires 2
-- Records, for each version, the oldest drover that can run against the schema once it is
-- applied: one that knows at least the version in requires. Migrate refuses a schema whose
-- greatest requires is beyond what it knows. This step itself requires 2, since the
-- releases before it refuse every newer schema.
ALTER TABLE /* TEMPLATE: schema */migration ADD COLUMN requires integer NOT NULL DEFAULT 0;
