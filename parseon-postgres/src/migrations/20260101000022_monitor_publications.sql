CREATE TABLE monitor_publications (
    monitor_id BIGINT PRIMARY KEY REFERENCES monitors(id) ON DELETE CASCADE,
    active_id BIGINT NOT NULL UNIQUE REFERENCES monitors(id) ON DELETE RESTRICT,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (monitor_id <> active_id)
);
