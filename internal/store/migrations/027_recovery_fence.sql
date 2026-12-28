-- ADR 0019. pg_dump stores a REFRESH, not the contents of this view.
-- A logical restore gets a new instance ID; a restart keeps the same ID.
-- Physical copies still require an independent deployment fence.
CREATE MATERIALIZED VIEW privacy_database_instance AS
    SELECT gen_random_uuid() AS instance_id;

-- Only the migration of a trusted live installation enrolls it initially.
-- Running migrate again on a restored schema cannot renew this binding.
CREATE TABLE privacy_runtime (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    instance_id UUID NOT NULL
);
INSERT INTO privacy_runtime (installation_id, instance_id)
SELECT installation_id, instance_id FROM privacy_installation CROSS JOIN privacy_database_instance;

CREATE TABLE privacy_recovery_check (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    staging_id UUID NOT NULL,
    verification_id UUID NOT NULL,
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    revision BIGINT NOT NULL CHECK (revision >= 0),
    backup_id UUID NOT NULL REFERENCES privacy_backups(backup_id),
    sha256 TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    suppressed_people BIGINT NOT NULL CHECK (suppressed_people >= 0),
    repeated BOOLEAN NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE privacy_recovery_approvals (
    verification_id UUID PRIMARY KEY,
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    revision BIGINT NOT NULL CHECK (revision >= 0),
    backup_id UUID NOT NULL REFERENCES privacy_backups(backup_id),
    instance_id UUID NOT NULL UNIQUE,
    ticket_id UUID NOT NULL UNIQUE,
    approved_by NAME NOT NULL DEFAULT session_user,
    approved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER protect_recovery_approvals BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_recovery_approvals
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
REVOKE ALL ON privacy_runtime, privacy_database_instance, privacy_recovery_check, privacy_recovery_approvals FROM PUBLIC;

CREATE VIEW privacy_runtime_status AS
    SELECT EXISTS (
        SELECT 1 FROM privacy_runtime r JOIN privacy_database_instance d USING (instance_id)
        JOIN privacy_installation i USING (installation_id)
    ) AND NOT EXISTS (SELECT 1 FROM privacy_recovery_check)
      AND to_regnamespace('uatu_authority') IS NULL AS admitted;
