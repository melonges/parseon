CREATE TABLE result_pagination_key (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    secret BYTEA NOT NULL
);
INSERT INTO result_pagination_key(secret) VALUES (uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()));

DO $$
DECLARE
    monitor RECORD;
    col RECORD;
    tbl TEXT;
    n INTEGER;
BEGIN
    FOR monitor IN SELECT id, kind FROM monitors LOOP
        tbl := format('monitor_%s_results', monitor.id);
        n := 0;
        FOR col IN SELECT attname FROM pg_attribute
            WHERE attrelid = tbl::regclass AND attnum > (CASE WHEN monitor.kind = 'call' THEN 2 ELSE 3 END)
                AND NOT attisdropped ORDER BY attnum LOOP
            EXECUTE format('ALTER TABLE %I RENAME COLUMN %I TO %I', tbl, col.attname, 'parseon:rename:' || n);
            n := n + 1;
        END LOOP;
        FOR i IN 0..n-1 LOOP
            EXECUTE format('ALTER TABLE %I RENAME COLUMN %I TO %I', tbl, 'parseon:rename:' || i, 'p' || i);
        END LOOP;
        EXECUTE format('ALTER TABLE %I ADD block_hash BYTEA, ADD transaction_index BIGINT DEFAULT -1 NOT NULL,
            ADD generation BIGINT, ADD source_address BYTEA', tbl);
        EXECUTE format('CREATE INDEX ON %I(block_number, %I, tx_hash)', tbl,
            CASE WHEN monitor.kind = 'call' THEN 'transaction_index' ELSE 'log_index' END);
    END LOOP;
END $$;
