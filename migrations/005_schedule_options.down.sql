ALTER TABLE /* TEMPLATE: schema */schedule
    DROP COLUMN run_on_start,
    DROP COLUMN max_attempts,
    DROP COLUMN unique_while_unfinished;
