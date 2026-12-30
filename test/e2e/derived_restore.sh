#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Called by the retention drills while their isolated schemas exist.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${UATU_DRILL_SOCKET:?use a disposable PostgreSQL cluster}"
schema=$1
stage=${2:-derived}
[[ $schema =~ ^uatu_test_[0-9a-f]{32}$ && $UATU_DRILL_SOCKET == /* ]]
unset PGSERVICE PGHOSTADDR
export PGHOST="$UATU_DRILL_SOCKET" PGUSER="${PGUSER:-postgres}" PGDATABASE=postgres
db="uatu_derived_${$}_${RANDOM}"
createdb "$db"
trap 'dropdb "$db"' EXIT
work=$(mktemp -d)
trap 'rm -rf "$work"; dropdb "$db"' EXIT
sql() { psql -X -qAt -v ON_ERROR_STOP=1 -d "$db" "$@"; }
capture=$(sql -c 'SELECT clock_timestamp()')
pg_dump -Fc --no-privileges --schema="$schema" -f "$work/clean.dump" postgres
digest=$(shasum -a 256 "$work/clean.dump" | cut -d' ' -f1)
load() { pg_restore --exit-on-error --no-owner --no-privileges -d "$db" "$work/clean.dump"; }
load
sql -c "ALTER SCHEMA $schema RENAME TO uatu_authority"
backup=$(sql -c 'SELECT gen_random_uuid()')
sql -v id="$backup" -v captured="$capture" -v digest="$digest" <<'SQL'
SET search_path = uatu_authority;
INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
SELECT :'id', :'id', installation_id, revision, :'captured', :'digest' FROM privacy_installation;
SQL
load
sql -c "ALTER SCHEMA public RENAME TO empty_schema; ALTER SCHEMA $schema RENAME TO public"
installation=$(sql -c 'SELECT installation_id FROM uatu_authority.privacy_installation')
revision=$(sql -c 'SELECT revision FROM uatu_authority.privacy_installation')
reconcile() {
    sql -v installation_id="$installation" -v revision="$revision" -v backup_id="$backup" \
        -v sha256="$digest" -f internal/store/recovery/reconcile.sql
}
for attempt in 1 2; do
    reconcile
    if [[ $stage == shared ]]; then
        [[ $(sql -c "SELECT count(*) = 1 FROM privacy_commit_versions v
            JOIN raw_events r ON r.id = v.raw_event_id
            JOIN normalized_events n ON n.raw_event_id = v.raw_event_id
            JOIN event_people ep ON ep.normalized_event_id = n.id AND ep.person_id = v.person_id
            WHERE n.is_current AND ep.role = 'co_author' AND n.project = '' AND n.url = ''
              AND r.actor_keys = '[]' AND r.payload = '{}' AND (SELECT count(*) FROM raw_events) = 1") == t ]]
        continue
    fi
    if [[ $stage == mixed ]]; then
        [[ $(sql -c "SELECT count(*) = 3 AND bool_and(o = a AND o.key_fingerprint IS NULL)
            AND EXISTS (SELECT 1 FROM privacy_states WHERE legal_hold_until > now())
            AND EXISTS (SELECT 1 FROM identity_operations WHERE kind = 'redact' AND created_at IS NULL)
            FROM identity_operations o JOIN uatu_authority.identity_operations a USING (id)
            WHERE o.kind IN ('split','claim') OR o.idempotency_key = 'hold'") == t ]]
        continue
    fi
    if [[ $stage == api ]]; then
        [[ $(sql -c "SELECT EXISTS (SELECT 1 FROM privacy_audit_batches WHERE stage = 'expire')
            AND NOT EXISTS (SELECT 1 FROM raw_events)
            AND NOT EXISTS (SELECT 1 FROM identity_keys)
            AND NOT EXISTS (SELECT 1 FROM persons p JOIN privacy_states ps ON ps.person_id = p.id
                            WHERE ps.takedown_at IS NOT NULL AND p.display_name IS NOT NULL)") == t ]]
        continue
    fi
    if [[ $stage == audit ]]; then
        [[ $(sql -c "SELECT EXISTS (SELECT 1 FROM privacy_audit_batches WHERE stage = 'expire')
            AND NOT EXISTS (SELECT 1 FROM privacy_held_names)
            AND NOT EXISTS (SELECT 1 FROM raw_events)
            AND NOT EXISTS (SELECT 1 FROM identity_operations
                            WHERE evidence IS NOT NULL OR created_at IS NOT NULL OR idempotency_key IS NOT NULL)") == t ]]
        continue
    fi
    if [[ $stage == partial ]]; then
        [[ $(sql -c "SELECT count(*) = 1 AND bool_and(r = a AND r.external_id = 'shared')
            AND (SELECT count(*) FROM privacy_raw_removals WHERE category = 'event') = 2
            AND NOT EXISTS (SELECT 1 FROM privacy_raw_batches WHERE complete)
            AND (SELECT count(*) FROM identity_assignments) = 2
            AND EXISTS (SELECT 1 FROM privacy_states WHERE legal_hold_until > now())
            AND NOT EXISTS (SELECT 1 FROM normalized_events WHERE is_current)
            FROM raw_events r FULL JOIN uatu_authority.raw_events a USING (id)") == t ]]
        continue
    fi
    if [[ $stage == raw ]]; then
        [[ $(sql -c "SELECT EXISTS (SELECT 1 FROM privacy_raw_batches WHERE complete)
            AND NOT EXISTS (SELECT 1 FROM raw_events)
            AND NOT EXISTS (SELECT 1 FROM identity_claims)
            AND NOT EXISTS (SELECT 1 FROM raw_event_actor_keys)
            AND NOT EXISTS (SELECT 1 FROM normalized_events)") == t ]]
        continue
    fi
    [[ $(sql -c "SELECT EXISTS (SELECT 1 FROM privacy_derived_batches WHERE complete)
        AND EXISTS (SELECT 1 FROM privacy_derived_events WHERE exclusive_owner)
        AND EXISTS (SELECT 1 FROM raw_events)
        AND NOT EXISTS (SELECT 1 FROM normalized_events)
        AND NOT EXISTS (SELECT 1 FROM jobs)") == t ]]
done

# Exercise the same fault on staging and after transfer to the final copy.
staging=$db
trap 'rm -rf "$work"; dropdb "$staging"' EXIT
verification=$(sql -c 'SELECT verification_id FROM privacy_recovery_check WHERE repeated')
[[ -n $verification ]]
pg_dump -Fc --no-privileges --schema=public -f "$work/verified.dump" "$staging"
if [[ $stage == api ]]; then
    fault="UPDATE persons SET display_name = 'resurrected' WHERE id IN (SELECT person_id FROM privacy_derived_batches)"
    expected='derived cleanup differs or erased records remain'
elif [[ $stage == shared ]]; then
    fault="UPDATE normalized_events SET title = 'resurrected'"
    expected='shared commit differs or contains restricted evidence'
elif [[ $stage == audit || $stage == mixed ]]; then
    fault="UPDATE identity_operations SET key_fingerprint = NULL, idempotency_key = 'restored',
        actor = 'fixture', request_id = 'fixture', evidence = '{\"reason\":\"restored\"}', created_at = now()
        WHERE kind = 'redact'"
    expected='audit retention differs or erased evidence remains'
elif [[ $stage == raw || $stage == partial ]]; then
    # Simulate corruption under a different UUID with the same source ID.
    fault="ALTER TABLE raw_events DISABLE TRIGGER suppress_raw_event;
        INSERT INTO raw_events (id,forge_instance_id,external_id,kind,payload,payload_schema_version)
        SELECT gen_random_uuid(),id,'identity-generation-event','change','{}',1 FROM forge_instances;
        ALTER TABLE raw_events ENABLE TRIGGER suppress_raw_event"
    expected='raw erasure differs or erased records remain'
else
    # Canceled jobs pass the queued/running check but still violate erasure.
    fault="INSERT INTO jobs (id,person_id,forge_instance_id,source_key,status)
        SELECT gen_random_uuid(), p.id, f.id, 'github_history', 'canceled' FROM persons p CROSS JOIN forge_instances f"
    expected='derived cleanup differs or erased records remain'
fi
reject_fault() {
    sql -c "$fault"
    if "$@" >"$work/log" 2>&1; then
        echo "unexpectedly accepted $stage data during $1" >&2
        exit 1
    fi
    grep -Fq "$expected" "$work/log" || { cat "$work/log" >&2; exit 1; }
    [[ $(sql -c 'SELECT admitted FROM privacy_runtime_status') == f ]]
    [[ $(sql -c 'SELECT verification_id FROM privacy_recovery_check') == "$verification" ]]
}
# Swap two revisions without leaving a gap. On staging corrupt both copies
# identically so equality with the authority cannot mask a missing order check.
reject_order() {
    local phase=$1 prerequisite=$2 dependent=$3 predicate=$4
    local before after schema kind fault='' expected='invalid deletion stage order'
    before=$(sql -c "SELECT revision FROM privacy_${prerequisite}_batches WHERE complete")
    after=$(sql -c "SELECT min(revision) FROM privacy_${dependent}_batches WHERE $predicate")
    [[ $before =~ ^[0-9]+$ && $after =~ ^[0-9]+$ && $before -lt $after ]]
    for schema in public uatu_authority; do
        if [[ $schema == uatu_authority && $phase == approve ]]; then
            continue
        fi
        for kind in "$prerequisite" "$dependent"; do
            fault+="
                ALTER TABLE $schema.privacy_${kind}_batches DISABLE TRIGGER protect_${kind}_batches;
                UPDATE $schema.privacy_${kind}_batches
                SET revision = CASE revision WHEN $before THEN $after ELSE $before END
                WHERE revision IN ($before,$after);
                ALTER TABLE $schema.privacy_${kind}_batches ENABLE TRIGGER protect_${kind}_batches;"
        done
    done
    reject_fault "$phase"
    # Swap back before testing the original data corruption case.
    sql -c "$fault"
}
reject_stage_faults() {
    case "$stage" in
        partial) reject_order "$1" derived raw true ;;
        mixed) reject_order "$1" derived audit "stage = 'minimize'" ;;
        audit) reject_order "$1" raw audit "stage = 'expire'" ;;
    esac
    reject_fault "$1"
}
reject_stage_faults reconcile
approve() {
    sql -v installation_id="$installation" -v revision="$revision" -v backup_id="$backup" \
        -v sha256="$digest" -v verification_id="$verification" -v instance_id="$instance" \
        -v ticket_id="$ticket" -f internal/store/recovery/approve.sql
}
for copy in damaged clean; do
    db="${staging}_${copy}"
    if [[ $stage == api && $copy == clean ]]; then
        db="${schema}_approved"
    fi
    createdb "$db"
    trap 'rm -rf "$work"; dropdb "$db"; dropdb "$staging"' EXIT
    sql -c 'DROP SCHEMA public'
    pg_restore --exit-on-error --no-owner --no-privileges -d "$db" "$work/verified.dump"
    instance=$(sql -c 'SELECT instance_id FROM privacy_database_instance')
    ticket=$(sql -c 'SELECT gen_random_uuid()')
    if [[ $copy == damaged ]]; then
        reject_stage_faults approve
        [[ $(sql -c "SELECT count(*) FROM privacy_recovery_approvals WHERE ticket_id = '$ticket'") == 0 ]]
    else
        approve
        [[ $(sql -c 'SELECT admitted FROM privacy_runtime_status') == t ]]
    fi
    # The HTTP drill takes ownership of the approved copy for replay checks.
    if [[ $stage != api || $copy != clean ]]; then
        dropdb "$db"
    fi
    trap 'rm -rf "$work"; dropdb "$staging"' EXIT
done
echo "Pre-backup $stage restore and approval drill passed"
