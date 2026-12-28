#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Use a disposable PostgreSQL cluster with local peer/trust authentication.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${UATU_DRILL_SOCKET:?set UATU_DRILL_SOCKET to the isolated PostgreSQL socket directory}"
: "${UATU_DRILL_BINARY:?set UATU_DRILL_BINARY to the uatu binary with migration 027}"
[[ $UATU_DRILL_SOCKET == /* && $UATU_DRILL_SOCKET != *[?\&]* ]]
export PGHOST="$UATU_DRILL_SOCKET" PGUSER="${PGUSER:-postgres}" PGDATABASE=postgres
unset PGSERVICE PGHOSTADDR
db="uatu_drill_${$}_${RANDOM}"
createdb "$db"
trap 'dropdb "$db"' EXIT
work=$(mktemp -d)
trap 'rm -rf "$work"; dropdb "$db"' EXIT
sql() { psql -X -qAt -v ON_ERROR_STOP=1 -d "$db" "$@"; }
UATU_DATABASE_URL="postgres://${PGUSER}@/${db}?host=${PGHOST}&sslmode=disable" \
    UATU_DB_SSLMODE=disable "$UATU_DRILL_BINARY" migrate

sql <<'SQL'
INSERT INTO persons (id, display_name) VALUES
 ('00000000-0000-0000-0000-000000000001',NULL),
 ('00000000-0000-0000-0000-000000000002','Private'),
 ('00000000-0000-0000-0000-000000000003','Unrelated');
INSERT INTO forge_instances VALUES (gen_random_uuid(), 'github', 'https://github.com', now());
INSERT INTO identity_keys (id, forge_instance_id, kind, value, normalized_value)
SELECT gen_random_uuid(), id, 'login', 'fixture', 'fixture' FROM forge_instances;
INSERT INTO identity_claims (id, identity_key_id, person_id, method, disposition)
SELECT gen_random_uuid(), k.id, p.id, 'fixture', 'accepted'
FROM identity_keys k CROSS JOIN persons p WHERE p.display_name = 'Private';
INSERT INTO identity_assignments (identity_key_id, person_id, claim_id)
SELECT identity_key_id, person_id, id FROM identity_claims;
INSERT INTO raw_events (id, forge_instance_id, external_id, kind, payload, payload_schema_version)
SELECT gen_random_uuid(), id, 'fixture', 'issue', '{"fixture":true}', 1 FROM forge_instances;
INSERT INTO normalized_events (id, raw_event_id, normalizer_version, action_key, kind, occurred_at)
SELECT gen_random_uuid(), id, 1, 'opened', 'issue_opened', now() FROM raw_events;
INSERT INTO event_people (normalized_event_id, person_id, role, occurred_at, identity_claim_id)
SELECT n.id, a.person_id, 'author', n.occurred_at, a.claim_id
FROM normalized_events n CROSS JOIN identity_assignments a;
INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
SELECT gen_random_uuid(), 'takedown', id, 'before', repeat('a',64), 'drill', 1000
FROM persons WHERE display_name IS NULL;
-- Simulated pre-backup tombstone, not a destructive worker.
INSERT INTO privacy_states (person_id, takedown_at, retention_policy, deletion_state)
SELECT person_id, now(), '{"derived_days":30,"raw_days":90,"audit_days":365,"backup_days":35}', 'deleted'
FROM identity_operations;
INSERT INTO jobs (id, person_id, forge_instance_id, source_key, status, lease_owner, fencing_token, lease_expires_at)
SELECT gen_random_uuid(), p.id, f.id, 'github_history', 'running', 'old', gen_random_uuid(), now() + interval '1 hour'
FROM persons p CROSS JOIN forge_instances f WHERE p.display_name = 'Private';
INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
SELECT gen_random_uuid(), 'export', id, 'export', repeat('b',64), 'drill', 1001
FROM persons WHERE display_name = 'Private';
INSERT INTO privacy_exports (id, operation_id, person_id, format, content)
SELECT gen_random_uuid(), id, person_id, 'json', '[]' FROM identity_operations WHERE kind = 'export';
SQL
capture=$(sql -c 'SELECT clock_timestamp()')
pg_dump -Fc --no-privileges -f "$work/candidate.dump" "$db"
check_fenced() {
    local mode
    for mode in serve collect; do
        if UATU_DATABASE_URL="postgres://${PGUSER}@/${db}?host=${PGHOST}&sslmode=disable" \
            UATU_API_KEY=disposable-only-not-a-real-api-key UATU_ADDR=invalid \
            UATU_USERS='' GITHUB_TOKEN=fixture "$UATU_DRILL_BINARY" "$mode" >"$work/fence" 2>&1; then
            echo "unexpectedly admitted $mode" >&2
            exit 1
        fi
        grep -Fq 'database is fenced' "$work/fence" || { cat "$work/fence" >&2; exit 1; }
    done
}
digest=$(shasum -a 256 "$work/candidate.dump" | cut -d' ' -f1)
backup=$(sql -c 'SELECT gen_random_uuid()')
expired_root=00000000-0000-0000-0000-000000000099
expired_copy=00000000-0000-0000-0000-000000000098
destroyed_root=00000000-0000-0000-0000-000000000100
destroyed_copy=00000000-0000-0000-0000-000000000101
sql -v id="$backup" -v captured="$capture" -v digest="$digest" \
    -v expired_root="$expired_root" -v expired_copy="$expired_copy" \
    -v destroyed_root="$destroyed_root" -v destroyed_copy="$destroyed_copy" <<'SQL'
INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
SELECT :'id', :'id', installation_id, revision, :'captured', :'digest' FROM privacy_installation;
INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
SELECT :'expired_root', :'expired_root', installation_id, revision,
       :'captured'::text::timestamptz - interval '40 days', :'digest' FROM privacy_installation;
INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
SELECT :'expired_copy', :'expired_root', installation_id, revision,
       :'captured'::text::timestamptz - interval '40 days', :'digest' FROM privacy_installation;
INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
SELECT :'destroyed_root', :'destroyed_root', installation_id, revision, :'captured', :'digest'
FROM privacy_installation;
INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
SELECT :'destroyed_copy', :'destroyed_root', installation_id, revision, :'captured', :'digest'
FROM privacy_installation;
INSERT INTO privacy_backup_destructions (backup_id, receipt)
SELECT :'destroyed_root'::uuid, gen_random_uuid()
UNION ALL SELECT :'destroyed_copy'::uuid, gen_random_uuid();
INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
SELECT gen_random_uuid(), 'takedown', id, 'after', repeat('c',64), 'drill', 1002
FROM persons WHERE display_name = 'Private';
INSERT INTO privacy_states (person_id, takedown_at, retention_policy, deletion_state, legal_hold_until)
SELECT person_id, now(), '{"derived_days":30,"raw_days":90,"audit_days":365,"backup_days":35}',
       'takedown_pending', now() + interval '60 days' FROM identity_operations WHERE idempotency_key = 'after';
UPDATE normalized_events SET is_current=false;
UPDATE jobs SET status='canceled', lease_owner='', lease_expires_at=NULL, fencing_token=NULL;
INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
SELECT gen_random_uuid(), 'redact', id, 'clear', repeat('d',64), 'drill', 1003
FROM persons WHERE display_name = 'Private';
UPDATE privacy_installation SET revision = revision + 1;
INSERT INTO privacy_redactions (revision, installation_id, person_id, operation_id)
SELECT revision, installation_id, person_id, id FROM privacy_installation CROSS JOIN identity_operations WHERE kind = 'redact';
INSERT INTO privacy_held_names SELECT operation_id, 'Private' FROM privacy_redactions;
UPDATE persons SET display_name = NULL WHERE display_name = 'Private';
ALTER SCHEMA public RENAME TO uatu_authority;
CREATE SCHEMA public;
SQL
pg_restore --exit-on-error --no-owner --no-privileges -d "$db" "$work/candidate.dump"
check_fenced
installation=$(sql -c 'SELECT installation_id FROM uatu_authority.privacy_installation')
reconcile() {
    sql -v installation_id="$1" -v revision="$2" -v backup_id="$3" -v sha256="$4" \
        -f internal/store/recovery/reconcile.sql
}
reject() {
    local expected=$1
    shift
    if reconcile "$@" >"$work/log" 2>&1; then
        echo "unsafe recovery accepted" >&2
        exit 1
    fi
    grep -Fq "$expected" "$work/log" || { cat "$work/log" >&2; exit 1; }
    [[ $(sql -c 'SELECT revision FROM privacy_installation') == 1 ]]
}
reject 'authority mismatch' "$installation" 4 "$backup" "$digest"
reject 'authority mismatch' "$installation" 3 "$backup" "wrong"
reject 'authority mismatch' "$backup" 3 "$backup" "$digest"
reject 'authority mismatch' "$installation" 3 "$expired_root" "$digest"
sql -c "UPDATE persons SET merged_into='00000000-0000-0000-0000-000000000003' WHERE display_name='Private'"
reject 'identity mapping' "$installation" 3 "$backup" "$digest"
sql -c 'UPDATE persons SET merged_into=NULL'
sql -c 'UPDATE uatu_authority.privacy_installation SET revision=4'
reject 'missing or divergent' "$installation" 4 "$backup" "$digest"
sql -c 'UPDATE uatu_authority.privacy_installation SET revision=3'
reject 'authority mismatch' "$installation" 3 "$expired_copy" "$digest"
check_fenced
reject 'authority mismatch' "$installation" 3 "$destroyed_copy" "$digest"
check_fenced
sql -c "ALTER TABLE jobs ADD CONSTRAINT drill_interrupt CHECK (status <> 'canceled')"
reject 'drill_interrupt' "$installation" 3 "$backup" "$digest"
check_fenced
[[ $(sql -c "SELECT (SELECT count(*) FROM privacy_exports) = 1
    AND (SELECT count(*) FROM privacy_states) = 1
    AND EXISTS (SELECT 1 FROM persons WHERE display_name='Private')") == t ]]
sql -c 'ALTER TABLE jobs DROP CONSTRAINT drill_interrupt'
for attempt in 1 2; do
    reconcile "$installation" 3 "$backup" "$digest"
    check_fenced
    [[ $(sql -c "SELECT (SELECT revision FROM privacy_installation) = 3
        AND (SELECT count(*) FROM privacy_revisions) = 3
        AND EXISTS (SELECT 1 FROM privacy_states WHERE deletion_state='deleted')
        AND EXISTS (SELECT 1 FROM privacy_states WHERE legal_hold_until > now())
        AND EXISTS (SELECT 1 FROM privacy_held_names WHERE display_name='Private')
        AND NOT EXISTS (SELECT 1 FROM persons WHERE display_name='Private')
        AND EXISTS (SELECT 1 FROM persons WHERE display_name='Unrelated')
        AND NOT EXISTS (SELECT 1 FROM normalized_events WHERE is_current)
        AND EXISTS (SELECT 1 FROM raw_events WHERE payload = '{\"fixture\":true}'::jsonb)
        AND EXISTS (SELECT 1 FROM privacy_ledger_events WHERE revision=2)
        AND EXISTS (SELECT 1 FROM privacy_ledger_claims WHERE revision=2)
        AND NOT EXISTS (SELECT 1 FROM privacy_exports)
        AND EXISTS (SELECT 1 FROM jobs WHERE status='canceled' AND fencing_token IS NULL)
        AND (SELECT count(*) FROM privacy_backup_destructions) = 2
        AND (SELECT count(*) FROM privacy_backup_inventory
             WHERE chain_id = '$destroyed_root' AND chain_destroyed) = 2") == t ]]
done
echo "Offline restore drill passed"
