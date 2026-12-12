-- When the queue was paused, or NULL while it runs. A paused queue's jobs are not claimed.
ALTER TABLE /* TEMPLATE: schema */queue ADD COLUMN paused_at timestamptz;
