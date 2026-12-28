-- ADR 0019. One independently erasable version per remaining contributor.
-- Keep only opaque references in the append-only history, even after that
-- contributor's own takedown. The original removal names the audit operation.
CREATE TABLE privacy_commit_versions (
    raw_event_id UUID PRIMARY KEY,
    original_id UUID NOT NULL CHECK (original_id <> raw_event_id),
    person_id UUID NOT NULL,
    category TEXT NOT NULL DEFAULT 'event' CHECK (category = 'event'),
    UNIQUE (original_id, person_id),
    FOREIGN KEY (category, original_id) REFERENCES privacy_raw_removals(category, record_id)
        DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX privacy_commit_owner ON privacy_commit_versions (person_id,raw_event_id);
CREATE TRIGGER protect_commit_versions BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_commit_versions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();

-- A replacement is final. It has neither upstream actor identities nor a
-- connector payload to re-normalize, even during a rolling upgrade.
CREATE FUNCTION protect_minimal_commit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    event_id UUID;
BEGIN
    IF TG_TABLE_NAME = 'raw_events' THEN
        event_id := OLD.id;
    ELSE
        event_id := NEW.raw_event_id;
    END IF;
    IF EXISTS (SELECT 1 FROM privacy_commit_versions WHERE raw_event_id = event_id) THEN
        RAISE EXCEPTION 'minimal commit is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER freeze_minimal_commit BEFORE UPDATE ON raw_events
    FOR EACH ROW EXECUTE FUNCTION protect_minimal_commit();
CREATE TRIGGER prevent_minimal_job BEFORE INSERT ON normalization_jobs
    FOR EACH ROW EXECUTE FUNCTION protect_minimal_commit();
CREATE TRIGGER prevent_minimal_actor BEFORE INSERT ON raw_event_actor_keys
    FOR EACH ROW EXECUTE FUNCTION protect_minimal_commit();
CREATE TRIGGER prevent_minimal_action BEFORE INSERT ON normalized_events
    FOR EACH ROW EXECUTE FUNCTION protect_minimal_commit();
