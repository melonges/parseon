ALTER TABLE monitors ADD COLUMN decode_policy TEXT NOT NULL DEFAULT 'strict'
    CHECK (decode_policy IN ('strict', 'quarantine'));

CREATE TABLE decode_exceptions (
    monitor_id BIGINT NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    position TEXT NOT NULL,
    candidate JSONB NOT NULL,
    PRIMARY KEY (monitor_id, position)
);
