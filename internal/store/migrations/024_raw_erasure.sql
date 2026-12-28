-- ADR 0019. Only the disposable drill writes these dispositions.
CREATE TABLE privacy_raw_batches (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    person_id UUID NOT NULL,
    policy_version BIGINT NOT NULL,
    operation_id UUID NOT NULL UNIQUE,
    complete BOOLEAN NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (person_id, policy_version) REFERENCES privacy_ledger(person_id, policy_version)
);
CREATE UNIQUE INDEX privacy_raw_complete ON privacy_raw_batches (person_id) WHERE complete;

-- These scoped fingerprints are restricted personal data. A shared original
-- gets one receipt, visible to every owner through privacy_derived_events.
CREATE TABLE privacy_raw_removals (
    operation_id UUID NOT NULL REFERENCES privacy_raw_batches(operation_id),
    category TEXT NOT NULL CHECK (category IN ('event','identity','account')),
    record_id UUID NOT NULL,
    fingerprint BYTEA NOT NULL CHECK (octet_length(fingerprint) = 32),
    PRIMARY KEY (category, record_id),
    UNIQUE (category, fingerprint)
);
CREATE TRIGGER protect_raw_batches BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_raw_batches
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
CREATE TRIGGER protect_raw_removals BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_raw_removals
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
    SELECT installation_id, revision, person_id, operation_id, 'delete' FROM privacy_raw_batches;

CREATE VIEW privacy_raw_deadlines AS
    SELECT d.person_id, d.policy_version,
           CASE WHEN d.outcome <> 'due' THEN d.outcome
                WHEN NOT EXISTS (SELECT 1 FROM privacy_derived_batches b WHERE b.person_id = d.person_id AND b.complete)
                    THEN 'review_required'
                WHEN l.raw_due > d.checked_at THEN 'early'
                ELSE 'due' END AS outcome
    FROM privacy_deletion_deadlines d LEFT JOIN privacy_ledger l USING (person_id, policy_version);

CREATE FUNCTION privacy_fingerprint(scope UUID, kind TEXT, value TEXT) RETURNS BYTEA
LANGUAGE sql STABLE AS $$
    SELECT sha256(uuid_send(installation_id) ||
                  uuid_send(coalesce(scope, '00000000-0000-0000-0000-000000000000'::uuid)) ||
                  convert_to(kind || ':' || value, 'UTF8')) FROM privacy_installation
$$;

-- Protect both direct writes and older collectors. Actor indexing runs
-- in the same transaction as the payload write.
CREATE FUNCTION reject_erased_record() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    token BYTEA;
    category_name TEXT := 'identity';
BEGIN
    IF NOT EXISTS (SELECT 1 FROM privacy_raw_removals) THEN
        RETURN NEW;
    END IF;
    IF TG_TABLE_NAME = 'raw_events' THEN
        category_name := 'event';
        token := privacy_fingerprint(NEW.forge_instance_id, 'event', NEW.external_id);
    ELSIF TG_TABLE_NAME = 'source_accounts' THEN
        category_name := 'account';
        token := privacy_fingerprint(NEW.forge_instance_id, 'account_id', NEW.account_id);
    ELSE
        token := privacy_fingerprint(NEW.forge_instance_id, NEW.kind, NEW.normalized_value);
    END IF;
    IF EXISTS (SELECT 1 FROM privacy_raw_removals WHERE category = category_name AND fingerprint = token) THEN
        RAISE EXCEPTION 'erased record suppressed';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER suppress_raw_event BEFORE INSERT OR UPDATE ON raw_events
    FOR EACH ROW EXECUTE FUNCTION reject_erased_record();
CREATE TRIGGER suppress_actor BEFORE INSERT OR UPDATE ON raw_event_actor_keys
    FOR EACH ROW EXECUTE FUNCTION reject_erased_record();
CREATE TRIGGER suppress_identity BEFORE INSERT OR UPDATE ON identity_keys
    FOR EACH ROW EXECUTE FUNCTION reject_erased_record();
CREATE TRIGGER suppress_account BEFORE INSERT OR UPDATE ON source_accounts
    FOR EACH ROW EXECUTE FUNCTION reject_erased_record();
