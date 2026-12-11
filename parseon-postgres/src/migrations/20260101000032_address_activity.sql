ALTER TABLE monitors
    ALTER COLUMN signature_hash DROP NOT NULL,
    DROP CONSTRAINT monitors_kind_check,
    DROP CONSTRAINT monitors_signature_hash_length,
    ADD CONSTRAINT monitors_kind_check CHECK (kind IN ('call', 'event', 'address_activity')),
    ADD CONSTRAINT monitors_signature_hash_length CHECK (
        (kind = 'address_activity' AND signature_hash IS NULL)
        OR (signature_hash IS NOT NULL AND (
            (kind = 'call' AND octet_length(signature_hash) = 4)
            OR (kind = 'event' AND octet_length(signature_hash) = 32)
        ))
    );
