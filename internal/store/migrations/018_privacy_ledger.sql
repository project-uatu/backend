-- ADR 0019. Serialize the upgrade with live identity changes (eventIdentityLockID).
SELECT pg_advisory_xact_lock(x'554154554C494E4B'::bigint);

CREATE INDEX identity_claims_history_idx ON identity_claims (identity_key_id)
    WHERE disposition IN ('accepted', 'superseded');

CREATE TABLE privacy_installation (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    installation_id UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
);
INSERT INTO privacy_installation DEFAULT VALUES;

-- References are deliberately independent of the lifetime of personal data
-- and operation audits. Only allowlisted policy fields enter the ledger.
CREATE TABLE privacy_ledger (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    installation_id UUID NOT NULL REFERENCES privacy_installation(installation_id),
    person_id UUID NOT NULL,
    operation_id UUID NOT NULL UNIQUE,
    policy_version BIGINT NOT NULL CHECK (policy_version > 0),
    takedown_at TIMESTAMPTZ NOT NULL,
    legal_hold_until TIMESTAMPTZ,
    deletion_state TEXT NOT NULL CHECK (deletion_state IN ('takedown_pending', 'takedown_complete', 'deleted')),
    derived_days INTEGER NOT NULL CHECK (derived_days BETWEEN 1 AND 36500),
    raw_days INTEGER NOT NULL CHECK (raw_days BETWEEN 1 AND 36500),
    audit_days INTEGER NOT NULL CHECK (audit_days BETWEEN 1 AND 36500),
    backup_days INTEGER NOT NULL CHECK (backup_days BETWEEN 1 AND 36500),
    derived_due TIMESTAMPTZ NOT NULL,
    raw_due TIMESTAMPTZ NOT NULL,
    audit_due TIMESTAMPTZ NOT NULL,
    UNIQUE (person_id, policy_version)
);

-- Historical owners are recovery candidates, not proof of current ownership.
CREATE TABLE privacy_ledger_claims (
    revision BIGINT NOT NULL REFERENCES privacy_ledger(revision),
    claim_id UUID NOT NULL,
    identity_key_id UUID NOT NULL,
    person_id UUID NOT NULL,
    PRIMARY KEY (revision, claim_id)
);
CREATE TABLE privacy_ledger_events (
    revision BIGINT NOT NULL REFERENCES privacy_ledger(revision),
    raw_event_id UUID NOT NULL,
    PRIMARY KEY (revision, raw_event_id)
);

CREATE FUNCTION reject_privacy_ledger_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'privacy ledger is append-only';
END $$;
CREATE TRIGGER protect_privacy_ledger BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_ledger
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
CREATE TRIGGER protect_privacy_claims BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_ledger_claims
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();
CREATE TRIGGER protect_privacy_events BEFORE UPDATE OR DELETE OR TRUNCATE ON privacy_ledger_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_privacy_ledger_mutation();

CREATE FUNCTION record_initial_takedown(state privacy_states) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    op UUID;
    head privacy_installation%ROWTYPE;
    derived INTEGER := (state.retention_policy->>'derived_days')::integer;
    raw INTEGER := (state.retention_policy->>'raw_days')::integer;
    audit INTEGER := (state.retention_policy->>'audit_days')::integer;
BEGIN
    SELECT id INTO STRICT op FROM identity_operations
    WHERE person_id = state.person_id AND kind = 'takedown';

    -- Unlike nextval(), this allocation rolls back with a failed transaction.
    UPDATE privacy_installation SET revision = revision + 1
    RETURNING * INTO STRICT head;
    INSERT INTO privacy_ledger
        (revision, installation_id, person_id, operation_id, policy_version,
         takedown_at, legal_hold_until, deletion_state, derived_days, raw_days,
         audit_days, backup_days, derived_due, raw_due, audit_due)
    VALUES (head.revision, head.installation_id, state.person_id, op, 1,
            state.takedown_at, state.legal_hold_until, state.deletion_state,
            derived, raw, audit, (state.retention_policy->>'backup_days')::integer,
            state.takedown_at + derived * interval '24 hours',
            state.takedown_at + raw * interval '24 hours',
            state.takedown_at + audit * interval '24 hours');

    INSERT INTO privacy_ledger_claims (revision, claim_id, identity_key_id, person_id)
    SELECT head.revision, c.id, c.identity_key_id, c.person_id
    FROM identity_claims c
    WHERE c.disposition IN ('accepted', 'superseded')
      AND c.identity_key_id IN (
          SELECT identity_key_id FROM identity_claims
          WHERE person_id = state.person_id AND disposition IN ('accepted', 'superseded'));

    INSERT INTO privacy_ledger_events (revision, raw_event_id)
    SELECT head.revision, ne.raw_event_id
    FROM event_people ep JOIN normalized_events ne ON ne.id = ep.normalized_event_id
    WHERE ep.person_id = state.person_id
    UNION
    SELECT head.revision, actor.raw_event_id
    FROM privacy_ledger_claims c
    JOIN identity_keys k ON k.id = c.identity_key_id
    JOIN raw_event_actor_keys actor ON actor.kind = k.kind
        AND actor.forge_instance_id = COALESCE(k.forge_instance_id, '00000000-0000-0000-0000-000000000000'::uuid)
        AND actor.normalized_value = k.normalized_value
    WHERE c.revision = head.revision AND c.person_id = state.person_id;
END $$;

-- Include writes from pre-upgrade replicas. Idempotent replays never write state.
CREATE FUNCTION capture_privacy_takedown() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.takedown_at IS NOT NULL AND (TG_OP = 'INSERT' OR OLD.takedown_at IS NULL) THEN
        PERFORM record_initial_takedown(NEW);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER capture_privacy_takedown AFTER INSERT OR UPDATE OF takedown_at ON privacy_states
    FOR EACH ROW EXECUTE FUNCTION capture_privacy_takedown();

DO $$
DECLARE
    state privacy_states%ROWTYPE;
BEGIN
    FOR state IN SELECT * FROM privacy_states WHERE takedown_at IS NOT NULL ORDER BY takedown_at, person_id LOOP
        PERFORM record_initial_takedown(state);
    END LOOP;
END $$;
