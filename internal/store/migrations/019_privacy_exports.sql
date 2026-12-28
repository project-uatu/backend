-- Only the derived artifact has a short lifetime. Its audit survives expiry.
ALTER TABLE identity_operations DROP CONSTRAINT identity_operations_kind_check;
ALTER TABLE identity_operations ADD CONSTRAINT identity_operations_kind_check
    CHECK (kind IN ('merge', 'split', 'rename', 'claim', 'takedown', 'export', 'download', 'redact', 'delete', 'retention'));

CREATE TABLE privacy_exports (
    id UUID PRIMARY KEY,
    operation_id UUID NOT NULL UNIQUE REFERENCES identity_operations(id),
    person_id UUID NOT NULL REFERENCES persons(id),
    format TEXT NOT NULL CHECK (format IN ('json', 'csv')),
    content BYTEA NOT NULL CHECK (octet_length(content) BETWEEN 1 AND 1048576),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT (clock_timestamp() + interval '24 hours')
);
CREATE INDEX privacy_exports_person_idx ON privacy_exports (person_id);
CREATE INDEX privacy_exports_expiry_idx ON privacy_exports (expires_at);

-- Also revoke when a rolling upgrade leaves older takedown writers running.
CREATE FUNCTION revoke_takedown_exports() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM privacy_exports WHERE person_id = NEW.person_id;
    RETURN NEW;
END $$;
CREATE TRIGGER revoke_takedown_exports AFTER INSERT OR UPDATE OF takedown_at ON privacy_states
    FOR EACH ROW WHEN (NEW.takedown_at IS NOT NULL) EXECUTE FUNCTION revoke_takedown_exports();
