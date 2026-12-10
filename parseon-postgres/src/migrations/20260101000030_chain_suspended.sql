ALTER TABLE chains ADD COLUMN suspended BOOLEAN NOT NULL DEFAULT FALSE;
UPDATE chains SET suspended = TRUE WHERE NOT enabled AND last_conflict IS NOT NULL;
