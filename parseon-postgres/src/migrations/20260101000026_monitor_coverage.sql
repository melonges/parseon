CREATE TABLE monitor_coverage (
    monitor_id BIGINT NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    through_block BIGINT NOT NULL,
    from_block BIGINT NOT NULL CHECK (from_block >= 0 AND from_block <= through_block),
    generation BIGINT NOT NULL,
    block_hash BYTEA NOT NULL CHECK (octet_length(block_hash) = 32),
    parent_hash BYTEA NOT NULL CHECK (octet_length(parent_hash) = 32),
    commit_id BYTEA NOT NULL CHECK (octet_length(commit_id) = 32),
    PRIMARY KEY (monitor_id, through_block)
);
CREATE INDEX monitor_coverage_commit ON monitor_coverage(commit_id);
