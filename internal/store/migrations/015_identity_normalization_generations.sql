-- Identity-driven normalization generations (ADR 0017).
-- Versions are allocated independently of connector normalizer versions so
-- identity operations can be claimed and audited without changing ordinary
-- collection jobs.
CREATE SEQUENCE identity_normalizer_version_seq START 1000;

ALTER TABLE identity_operations
    ADD COLUMN normalizer_version INTEGER;

UPDATE identity_operations
SET normalizer_version = nextval('identity_normalizer_version_seq')
WHERE normalizer_version IS NULL;

ALTER TABLE identity_operations
    ALTER COLUMN normalizer_version SET NOT NULL;

ALTER TABLE identity_operations
    ADD CONSTRAINT identity_operations_normalizer_version_check
    CHECK (normalizer_version > 0);

ALTER TABLE normalization_jobs
    ADD COLUMN identity_operation_id UUID REFERENCES identity_operations(id) ON DELETE RESTRICT;

CREATE INDEX normalization_jobs_identity_operation_idx
    ON normalization_jobs (identity_operation_id)
    WHERE identity_operation_id IS NOT NULL;

ALTER TABLE raw_event_normalization_state
    ADD COLUMN pending_version INTEGER
    CHECK (pending_version IS NULL OR pending_version > 0),
    ADD COLUMN identity_operation_id UUID REFERENCES identity_operations(id) ON DELETE RESTRICT;

CREATE INDEX raw_event_normalization_state_identity_idx
    ON raw_event_normalization_state (identity_operation_id)
    WHERE identity_operation_id IS NOT NULL;
