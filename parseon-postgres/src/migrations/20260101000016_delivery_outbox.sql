CREATE TABLE delivery_subscriptions (
    subscription TEXT PRIMARY KEY,
    destination TEXT NOT NULL,
    published BIGINT NOT NULL DEFAULT 0,
    acknowledged BIGINT NOT NULL DEFAULT 0,
    pending_bytes BIGINT NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    lease BIGINT NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    dead BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX delivery_ready ON delivery_subscriptions (destination, available_at, subscription)
    WHERE acknowledged < published AND NOT dead;
CREATE TABLE delivery_jobs (
    subscription TEXT NOT NULL REFERENCES delivery_subscriptions,
    sequence BIGINT NOT NULL,
    payload JSONB NOT NULL,
    size_bytes BIGINT NOT NULL,
    PRIMARY KEY (subscription, sequence)
);
