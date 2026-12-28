-- A redaction may precede takedown, so it shares the installation revision
-- counter but does not create a retention schedule or change its version.
CREATE TABLE privacy_redactions (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    person_id UUID NOT NULL,
    operation_id UUID NOT NULL UNIQUE,
    redacted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER protect_privacy_redactions BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_redactions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();

CREATE VIEW privacy_revisions AS
    SELECT installation_id, revision, person_id, operation_id,
           CASE WHEN policy_version = 1 THEN 'takedown' ELSE 'retention' END AS kind
    FROM privacy_ledger
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'redact' FROM privacy_redactions;

-- Restricted evidence is separate from replayable responses and recovery IDs.
CREATE TABLE privacy_held_names (
    operation_id UUID PRIMARY KEY REFERENCES privacy_redactions(operation_id),
    display_name TEXT NOT NULL
);
REVOKE ALL ON privacy_held_names FROM PUBLIC;
