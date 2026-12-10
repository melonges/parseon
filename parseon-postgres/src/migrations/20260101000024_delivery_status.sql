ALTER TABLE delivery_subscriptions ADD COLUMN http_status INTEGER;
ALTER TABLE delivery_jobs ADD COLUMN enqueued_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp;
