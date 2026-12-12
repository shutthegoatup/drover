-- drover:requires 15
-- Drops the tags columns, which no drover since schema version 15 reads or writes. Those
-- before it do, so they refuse this schema.
ALTER TABLE /* TEMPLATE: schema */job DROP COLUMN tags;
ALTER TABLE /* TEMPLATE: schema */schedule DROP COLUMN tags;
