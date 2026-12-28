-- ADR 0020. Record the operator's one-time enrollment authorization separately
-- from the ADR 0019 recovery approval. The temporary input is supplied only by
-- the migration runner; an empty input is used for fresh or already enrolled
-- databases.
CREATE TABLE privacy_upgrade_authorizations (
    installation_id UUID PRIMARY KEY REFERENCES privacy_installation(installation_id),
    purpose TEXT NOT NULL CHECK (purpose IN ('live','recovery')),
    ticket_id UUID NOT NULL UNIQUE,
    -- Original enrollment instance for the audit receipt. Admission uses the
    -- current privacy_runtime instance after a final restore and approval.
    instance_id UUID NOT NULL,
    authorized_by NAME NOT NULL DEFAULT session_user,
    authorized_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO privacy_upgrade_authorizations
    (installation_id,purpose,ticket_id,instance_id)
SELECT i.installation_id,a.purpose,a.ticket_id,d.instance_id
FROM pg_temp.uatu_upgrade_authorization a
CROSS JOIN privacy_installation i
CROSS JOIN privacy_database_instance d;
CREATE TRIGGER protect_upgrade_authorizations BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_upgrade_authorizations
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
REVOKE ALL ON privacy_upgrade_authorizations FROM PUBLIC;

CREATE OR REPLACE VIEW privacy_runtime_status AS
    SELECT EXISTS (
        SELECT 1 FROM privacy_runtime r JOIN privacy_database_instance d USING (instance_id)
        JOIN privacy_installation i USING (installation_id)
    ) AND NOT EXISTS (SELECT 1 FROM privacy_recovery_check)
      AND to_regnamespace('uatu_authority') IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM privacy_upgrade_authorizations u
          JOIN privacy_runtime r ON r.installation_id = u.installation_id
          WHERE u.purpose = 'recovery' AND NOT EXISTS (
              SELECT 1 FROM privacy_recovery_approvals p
              WHERE p.installation_id = u.installation_id
                AND p.instance_id = r.instance_id
                AND p.ticket_id <> u.ticket_id
                AND p.approved_at >= u.authorized_at
          )
      ) AS admitted;
