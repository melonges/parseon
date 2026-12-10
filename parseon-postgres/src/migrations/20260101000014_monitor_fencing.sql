ALTER TABLE monitors
    ADD COLUMN generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN cursor_hash BYTEA CHECK (octet_length(cursor_hash) = 32),
    ADD COLUMN last_commit_id BYTEA CHECK (octet_length(last_commit_id) = 32);

ALTER TABLE chains
    ADD COLUMN writer_owner TEXT,
    ADD COLUMN writer_epoch BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN writer_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity';

CREATE INDEX monitors_active_chain ON monitors (chain_id, id) WHERE enabled AND NOT completed;
