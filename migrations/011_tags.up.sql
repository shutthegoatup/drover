-- The job's tags, in the order sent, or NULL for none. A schedule's are given to its jobs.
ALTER TABLE /* TEMPLATE: schema */job ADD COLUMN tags text[];
ALTER TABLE /* TEMPLATE: schema */schedule ADD COLUMN tags text[];
