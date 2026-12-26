-- Privacy lifecycle state and operation kinds (ADR 0018).
ALTER TABLE identity_operations DROP CONSTRAINT IF EXISTS identity_operations_kind_check;
ALTER TABLE identity_operations
    ADD CONSTRAINT identity_operations_kind_check
    CHECK (kind IN ('merge', 'split', 'rename', 'claim', 'takedown', 'export', 'redact', 'delete', 'retention'));

CREATE TABLE privacy_states (
    person_id UUID PRIMARY KEY REFERENCES persons(id) ON DELETE RESTRICT,
    takedown_at TIMESTAMPTZ,
    retention_policy JSONB NOT NULL DEFAULT '{}'::jsonb,
    deletion_state TEXT NOT NULL DEFAULT 'active'
        CHECK (deletion_state IN ('active', 'takedown_pending', 'takedown_complete', 'deleted')),
    legal_hold_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX privacy_states_takedown_idx
    ON privacy_states (takedown_at) WHERE takedown_at IS NOT NULL;
