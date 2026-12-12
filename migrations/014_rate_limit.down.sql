ALTER TABLE /* TEMPLATE: schema */queue
    DROP COLUMN rate_counts,
    DROP COLUMN rate_ends,
    DROP COLUMN rate_period,
    DROP COLUMN rate_limit;
