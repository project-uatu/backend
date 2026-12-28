-- ADRs 0018 and 0019. No worker or API starts deletion. Each committed
-- batch advances the installation revision, never the retention version.
CREATE TABLE privacy_derived_batches (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    person_id UUID NOT NULL,
    policy_version BIGINT NOT NULL,
    operation_id UUID NOT NULL UNIQUE,
    complete BOOLEAN NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (person_id, policy_version) REFERENCES privacy_ledger(person_id, policy_version),
    UNIQUE (person_id, operation_id)
);
CREATE UNIQUE INDEX privacy_derived_complete ON privacy_derived_batches (person_id) WHERE complete;
CREATE TABLE privacy_derived_events (
    person_id UUID NOT NULL,
    raw_event_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    exclusive_owner BOOLEAN NOT NULL,
    PRIMARY KEY (person_id, raw_event_id),
    FOREIGN KEY (person_id, operation_id) REFERENCES privacy_derived_batches(person_id, operation_id)
);
CREATE INDEX privacy_derived_suppression ON privacy_derived_events (raw_event_id) WHERE exclusive_owner;
CREATE INDEX privacy_ledger_events_raw_idx ON privacy_ledger_events (raw_event_id);
CREATE TRIGGER protect_derived_batches BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_derived_batches
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
CREATE TRIGGER protect_derived_events BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_derived_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();

CREATE OR REPLACE VIEW privacy_revisions AS
    SELECT installation_id, revision, person_id, operation_id,
           CASE WHEN policy_version = 1 THEN 'takedown' ELSE 'retention' END AS kind
    FROM privacy_ledger
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'redact' FROM privacy_redactions
    UNION ALL
    SELECT installation_id, revision, person_id, operation_id, 'delete' FROM privacy_derived_batches;

-- A rolling upgrade may still have older normalization writers.
CREATE FUNCTION reject_removed_action() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM privacy_derived_events WHERE raw_event_id = NEW.raw_event_id AND exclusive_owner) THEN
        RAISE EXCEPTION 'derived action suppressed';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER prevent_removed_action BEFORE INSERT ON normalized_events
    FOR EACH ROW EXECUTE FUNCTION reject_removed_action();

-- No raw-stage scheduler is enabled. Completed derived stages must not
-- appear as fresh work even if every later deadline has already elapsed.
ALTER VIEW privacy_deletion_schedule RENAME TO privacy_deletion_deadlines;
CREATE VIEW privacy_deletion_schedule AS
    SELECT d.person_id, d.policy_version, d.checked_at,
           CASE WHEN b.complete AND d.outcome <> 'held' THEN 'review_required' ELSE d.outcome END AS outcome,
           d.derived_due, d.next_check_at
    FROM privacy_deletion_deadlines d LEFT JOIN privacy_derived_batches b
      ON b.person_id = d.person_id AND b.complete;
