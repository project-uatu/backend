-- ADRs 0018 and 0019. Keep the replay binding and safe result separate
-- from expiring operator evidence. No cleanup is scheduled by this migration.
CREATE FUNCTION privacy_operation_key(subject UUID, token TEXT) RETURNS BYTEA
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT sha256(uuid_send(subject) || convert_to(token, 'UTF8'))
$$;

ALTER TABLE identity_operations
    ADD COLUMN key_fingerprint BYTEA,
    ALTER COLUMN idempotency_key DROP NOT NULL,
    ALTER COLUMN actor DROP NOT NULL,
    ALTER COLUMN request_id DROP NOT NULL,
    ALTER COLUMN evidence DROP NOT NULL,
    ALTER COLUMN created_at DROP NOT NULL,
    ADD CONSTRAINT audit_retention_shape CHECK (
        (key_fingerprint IS NULL AND idempotency_key IS NOT NULL AND actor IS NOT NULL
         AND request_id IS NOT NULL AND evidence IS NOT NULL AND created_at IS NOT NULL)
        OR (key_fingerprint IS NOT NULL AND octet_length(key_fingerprint) = 32
            AND idempotency_key IS NULL AND evidence IS NULL AND target_person_id IS NULL
            AND ((actor IS NULL AND request_id IS NULL AND created_at IS NULL)
                 OR (actor IS NOT NULL AND actor ~ '^[0-9a-f]{64}$'
                     AND request_id IS NOT NULL AND request_id ~ '^[0-9a-f]{64}$' AND created_at IS NOT NULL)))
    );
-- The same unique index covers live requests and tombstones. A writer
-- using the old lookup cannot reuse an erased key.
CREATE UNIQUE INDEX identity_operations_replay ON identity_operations
    (person_id, coalesce(key_fingerprint, privacy_operation_key(person_id,idempotency_key)));
CREATE INDEX identity_operations_target ON identity_operations (target_person_id)
    WHERE target_person_id IS NOT NULL;

CREATE TABLE privacy_audit_batches (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    person_id UUID NOT NULL,
    policy_version BIGINT NOT NULL,
    operation_id UUID NOT NULL UNIQUE,
    stage TEXT NOT NULL CHECK (stage IN ('minimize','expire')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (person_id, policy_version) REFERENCES privacy_ledger(person_id, policy_version),
    UNIQUE (operation_id, stage)
);
CREATE TABLE privacy_audit_dispositions (
    operation_id UUID NOT NULL,
    stage TEXT NOT NULL,
    audit_id UUID NOT NULL REFERENCES identity_operations(id),
    PRIMARY KEY (audit_id, stage),
    FOREIGN KEY (operation_id, stage) REFERENCES privacy_audit_batches(operation_id, stage)
);
CREATE TRIGGER protect_audit_batches BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_audit_batches
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
CREATE TRIGGER protect_audit_dispositions BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_audit_dispositions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();

CREATE OR REPLACE VIEW privacy_revisions AS
    SELECT installation_id, revision, person_id, operation_id,
           CASE WHEN policy_version = 1 THEN 'takedown' ELSE 'retention' END AS kind
    FROM privacy_ledger
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'redact' FROM privacy_redactions
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'delete' FROM privacy_derived_batches
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'delete' FROM privacy_raw_batches
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'delete' FROM privacy_audit_batches;
