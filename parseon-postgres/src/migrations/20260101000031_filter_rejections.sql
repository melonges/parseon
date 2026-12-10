ALTER TABLE monitor_coverage ADD COLUMN filter_rejections_tracked BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE filter_rejections (
    monitor_id BIGINT NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    position BYTEA NOT NULL CHECK (octet_length(position) = 25),
    generation BIGINT NOT NULL,
    block_hash BYTEA NOT NULL CHECK (octet_length(block_hash) = 32),
    transaction_hash BYTEA NOT NULL CHECK (octet_length(transaction_hash) = 32),
    PRIMARY KEY (monitor_id, position)
);
