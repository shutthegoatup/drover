-- drover:breaking
-- Marks the versions that a drover which does not know them cannot run against. Any other
-- newer version keeps the schema compatible with the drover before it. This one is breaking
-- itself: the releases before it refuse every newer schema.
ALTER TABLE /* TEMPLATE: schema */migration ADD COLUMN breaking boolean NOT NULL DEFAULT false;
