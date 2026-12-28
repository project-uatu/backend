-- ADR 0019. The authoritative inventory lives with the lossless recovery
-- source. Never use an inventory recovered from the candidate backup itself.
CREATE TABLE privacy_backups (
    backup_id UUID PRIMARY KEY,
    chain_id UUID NOT NULL REFERENCES privacy_backups(backup_id),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    revision BIGINT NOT NULL CHECK (revision >= 0),
    captured_at TIMESTAMPTZ NOT NULL CHECK (isfinite(captured_at)),
    registered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (captured_at <= registered_at)
);
CREATE INDEX privacy_backups_chain_idx ON privacy_backups (chain_id);

CREATE TABLE privacy_backup_destructions (
    backup_id UUID PRIMARY KEY REFERENCES privacy_backups(backup_id),
    receipt UUID NOT NULL UNIQUE,
    confirmed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER protect_backup_inventory BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_backups
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
CREATE TRIGGER protect_backup_receipts BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_backup_destructions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();

-- A root references itself. Replicas and dependent archives must name that
-- root directly; no nested chains or registration against a stale revision.
CREATE FUNCTION check_backup_registration() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(x'554154554C494E4B'::bigint);
    IF NOT EXISTS (
        SELECT 1 FROM privacy_installation
        WHERE installation_id = NEW.installation_id AND revision = NEW.revision
    ) THEN
        RAISE EXCEPTION 'backup does not match current installation and revision';
    END IF;
    IF NEW.backup_id <> NEW.chain_id AND NOT EXISTS (
        SELECT 1 FROM privacy_backups b
        WHERE b.backup_id = NEW.chain_id AND b.chain_id = b.backup_id
          AND b.captured_at <= NEW.captured_at AND b.revision <= NEW.revision
    ) THEN
        RAISE EXCEPTION 'invalid backup chain root';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER validate_backup BEFORE INSERT ON privacy_backups
    FOR EACH ROW EXECUTE FUNCTION check_backup_registration();

-- Full-installation backups use a conservative 35-day ceiling. Include the
-- policies in force at capture and every subsequent tightening. A later
-- relaxation cannot revive a copy or penalize unrelated future chains.
CREATE VIEW privacy_backup_inventory AS
WITH policies AS (
    SELECT backup_days, lead(revision) OVER (PARTITION BY person_id ORDER BY policy_version) AS replaced_at
    FROM privacy_ledger
), roots AS (
    SELECT root.backup_id, root.captured_at + least(35, min(p.backup_days)) * interval '24 hours' AS expires_at
    FROM privacy_backups root LEFT JOIN policies p ON p.replaced_at IS NULL OR p.replaced_at > root.revision
    WHERE root.backup_id = root.chain_id GROUP BY root.backup_id
), copies AS (
    SELECT b.*, root.expires_at,
           d.receipt, d.confirmed_at
    FROM privacy_backups b
    JOIN roots root ON root.backup_id = b.chain_id
    LEFT JOIN privacy_backup_destructions d ON d.backup_id = b.backup_id
)
SELECT copies.*,
       CASE WHEN receipt IS NOT NULL THEN 'destroyed'
            WHEN expires_at <= statement_timestamp() THEN 'expired'
            ELSE 'available' END AS status,
       bool_and(receipt IS NOT NULL) OVER (PARTITION BY chain_id) AS chain_destroyed
FROM copies;
