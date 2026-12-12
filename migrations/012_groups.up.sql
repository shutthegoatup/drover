-- The group a job runs in, which the queue's max_running_per_group limits, or '' for none.
-- A schedule's is given to its jobs. Compared byte by byte, so that claims walk groups in
-- the same order whatever the database's collation.
ALTER TABLE /* TEMPLATE: schema */job ADD COLUMN group_key text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE /* TEMPLATE: schema */schedule ADD COLUMN group_key text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE /* TEMPLATE: schema */queue
    ADD COLUMN max_running_per_group integer CHECK (max_running_per_group > 0);
