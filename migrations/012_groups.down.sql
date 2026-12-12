ALTER TABLE /* TEMPLATE: schema */queue DROP COLUMN max_running_per_group;
ALTER TABLE /* TEMPLATE: schema */schedule DROP COLUMN group_key;
ALTER TABLE /* TEMPLATE: schema */job DROP COLUMN group_key;
