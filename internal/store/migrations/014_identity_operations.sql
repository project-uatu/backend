-- Durable identity-operation audit and idempotency state (ADR 0017).
-- The request hash binds a key to one operation without storing raw identity
-- values in the operation row. Results contain only safe response fields.
-- Person references restrict deletion until an explicit retention policy exists.
CREATE TABLE identity_operations (
    id UUID PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('merge', 'split', 'rename', 'claim')),
    person_id UUID NOT NULL REFERENCES persons(id) ON DELETE RESTRICT,
    target_person_id UUID REFERENCES persons(id) ON DELETE RESTRICT,
    idempotency_key TEXT NOT NULL CHECK (idempotency_key <> ''),
    request_hash TEXT NOT NULL CHECK (char_length(request_hash) = 64),
    actor TEXT NOT NULL CHECK (actor <> ''),
    request_id TEXT NOT NULL DEFAULT '',
    evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
    result JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (person_id, idempotency_key)
);

CREATE INDEX identity_operations_person_idx
    ON identity_operations (person_id, created_at, id);
