-- The worker that claimed the latest attempt, as it named itself.
ALTER TABLE /* TEMPLATE: schema */job ADD COLUMN attempted_by text;
