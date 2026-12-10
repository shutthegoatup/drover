ALTER TABLE /* TEMPLATE: schema */schedule
    ADD COLUMN run_on_start boolean NOT NULL DEFAULT false,
    ADD COLUMN max_attempts integer CHECK (max_attempts > 0),
    ADD COLUMN unique_while_unfinished boolean NOT NULL DEFAULT false;
