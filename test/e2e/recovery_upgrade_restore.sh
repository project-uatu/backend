#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Exercise ADR 0020 recovery authorization through a real restore and approval.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${UATU_DRILL_SOCKET:?use a disposable PostgreSQL cluster}"
: "${UATU_DRILL_BINARY:?set UATU_DRILL_BINARY to the uatu binary with migration 028}"
[[ $UATU_DRILL_SOCKET == /* ]]
unset PGSERVICE PGHOSTADDR
export PGHOST="$UATU_DRILL_SOCKET" PGUSER="${PGUSER:-postgres}" PGDATABASE=postgres

db="uatu_upgrade_${$}_${RANDOM}"
candidate="${db}_candidate"
authority="${db}_authority"
final="${db}_final"
verified="${db}_verified"
work=$(mktemp -d)
cleanup() {
    rm -rf "$work"
    for database in "$db" "$candidate" "$authority" "$final" "$verified"; do
        dropdb --if-exists "$database" >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT

sql() {
    local database=$1
    shift
    psql -X -qAt -v ON_ERROR_STOP=1 -d "$database" "$@"
}
run_migrate() {
    local database=$1 ticket=$2
    UATU_DATABASE_URL="postgres://${PGUSER}@/${database}?host=${PGHOST}&sslmode=disable" \
        UATU_DB_SSLMODE=disable "$UATU_DRILL_BINARY" migrate \
        --authorization=recovery --ticket="$ticket"
}
check_fenced() {
    local database=$1 mode
    for mode in serve collect; do
        if UATU_DATABASE_URL="postgres://${PGUSER}@/${database}?host=${PGHOST}&sslmode=disable" \
            UATU_API_KEY=disposable-only-not-a-real-api-key UATU_ADDR=invalid \
            UATU_USERS='' GITHUB_TOKEN=fixture "$UATU_DRILL_BINARY" "$mode" >"$work/fence" 2>&1; then
            echo "unexpectedly admitted $mode on $database" >&2
            exit 1
        fi
        grep -Fq 'database is fenced' "$work/fence" || { cat "$work/fence" >&2; exit 1; }
    done
}
check_unapproved() {
    local database=$1 mode
    for mode in serve collect; do
        if UATU_DATABASE_URL="postgres://${PGUSER}@/${database}?host=${PGHOST}&sslmode=disable" \
            UATU_API_KEY=disposable-only-not-a-real-api-key UATU_ADDR=invalid \
            UATU_USERS='' GITHUB_TOKEN=fixture "$UATU_DRILL_BINARY" "$mode" >"$work/fence" 2>&1; then
            echo "unexpectedly admitted $mode on $database" >&2
            exit 1
        fi
        grep -Fq 'schema is not compatible' "$work/fence" || { cat "$work/fence" >&2; exit 1; }
    done
}

createdb "$db"
sql "$db" -c 'CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now())'
for file in internal/store/migrations/*.sql; do
    base=${file##*/}
    version=${base%%_*}
    if ((10#$version > 26)); then
        break
    fi
    sql "$db" -f "$file" >/dev/null
    checksum=$(shasum -a 256 "$file" | cut -d' ' -f1)
    sql "$db" -v version="$version" -v name="$base" -v checksum="$checksum" <<'SQL'
INSERT INTO schema_migrations (version,name,checksum)
VALUES (:'version'::integer, :'name', :'checksum');
SQL
done
captured=$(sql "$db" -c 'SELECT clock_timestamp()')
pg_dump -Fc --no-privileges --schema=public -f "$work/base.dump" "$db"
digest=$(shasum -a 256 "$work/base.dump" | cut -d' ' -f1)
backup=$(sql "$db" -c 'SELECT gen_random_uuid()')
installation=$(sql "$db" -c 'SELECT installation_id FROM privacy_installation')
revision=$(sql "$db" -c 'SELECT revision FROM privacy_installation')
sql "$db" -v id="$backup" -v captured="$captured" -v digest="$digest" <<'SQL'
INSERT INTO privacy_backups (backup_id,chain_id,installation_id,revision,captured_at,sha256)
SELECT :'id',:'id',installation_id,revision,:'captured',:'digest' FROM privacy_installation;
SQL
pg_dump -Fc --no-privileges --schema=public -f "$work/source.dump" "$db"

reconcile() {
    sql "$final" -v installation_id="$installation" -v revision="$revision" \
        -v backup_id="$backup" -v sha256="${1:-$digest}" -f internal/store/recovery/reconcile.sql
}
stage() {
    createdb "$final"
    sql "$final" -c 'DROP SCHEMA public'
    pg_restore --exit-on-error --no-owner --no-privileges -d "$final" "$1"
    sql "$final" -c 'ALTER SCHEMA public RENAME TO uatu_authority;'
    pg_restore --exit-on-error --no-owner --no-privileges -d "$final" "$2"
}
# Rehearse legacy reconciliation separately, before receipt tables exist.
stage "$work/source.dump" "$work/base.dump"
reconcile
dropdb "$final"

createdb "$candidate"
createdb "$authority"
sql "$candidate" -c 'DROP SCHEMA public'
sql "$authority" -c 'DROP SCHEMA public'
pg_restore --exit-on-error --no-owner --no-privileges -d "$candidate" "$work/base.dump"
pg_restore --exit-on-error --no-owner --no-privileges -d "$authority" "$work/source.dump"
if UATU_DATABASE_URL="postgres://${PGUSER}@/${candidate}?host=${PGHOST}&sslmode=disable" \
    UATU_DB_SSLMODE=disable "$UATU_DRILL_BINARY" migrate >"$work/unapproved.log" 2>&1; then
    echo 'unapproved migration unexpectedly succeeded' >&2
    exit 1
fi
grep -Fq 'database upgrade requires explicit live or recovery authorization' "$work/unapproved.log"
check_unapproved "$candidate"
candidate_ticket=$(sql "$db" -c 'SELECT gen_random_uuid()')
authority_ticket=$candidate_ticket
run_migrate "$candidate" "$candidate_ticket"
run_migrate "$authority" "$authority_ticket"
check_fenced "$candidate"
check_fenced "$authority"

pg_dump -Fc --no-privileges --schema=public -f "$work/candidate.dump" "$candidate"
transfer_digest=$(shasum -a 256 "$work/candidate.dump" | cut -d' ' -f1)
pg_dump -Fc --no-privileges --schema=public -f "$work/authority.dump" "$authority"

stage "$work/authority.dump" "$work/candidate.dump"
if reconcile "$transfer_digest" >"$work/reconcile.log" 2>&1; then
    echo 'transfer digest unexpectedly accepted as original backup' >&2
    exit 1
fi
grep -Fq 'recovery point, checksum or authority mismatch' "$work/reconcile.log"
check_fenced "$final"
set_upgrade_ticket() {
    sql "$final" -v ticket="$1" <<'SQL'
ALTER TABLE public.privacy_upgrade_authorizations DISABLE TRIGGER protect_upgrade_authorizations;
UPDATE public.privacy_upgrade_authorizations SET ticket_id = :'ticket'::uuid;
ALTER TABLE public.privacy_upgrade_authorizations ENABLE TRIGGER protect_upgrade_authorizations;
SQL
}
divergent_ticket=$(sql "$db" -c 'SELECT gen_random_uuid()')
set_upgrade_ticket "$divergent_ticket"
if reconcile >"$work/reconcile.log" 2>&1; then
    echo 'divergent upgrade authorization unexpectedly succeeded' >&2
    exit 1
fi
grep -Fq 'upgrade authorization mismatch' "$work/reconcile.log"
check_fenced "$final"
set_upgrade_ticket "$candidate_ticket"
reconcile
first_verification=$(sql "$final" -c 'SELECT verification_id FROM privacy_recovery_check WHERE NOT repeated')
reconcile
verification=$(sql "$final" -c 'SELECT verification_id FROM privacy_recovery_check WHERE repeated')
[[ -n $first_verification && -n $verification && $first_verification != "$verification" ]]
check_fenced "$final"

pg_dump -Fc --no-privileges --schema=public -f "$work/verified.dump" "$final"
createdb "$verified"
sql "$verified" -c 'DROP SCHEMA public'
pg_restore --exit-on-error --no-owner --no-privileges -d "$verified" "$work/verified.dump"
final_instance=$(sql "$verified" -c 'SELECT instance_id FROM privacy_database_instance')
approval_ticket=$(sql "$db" -c 'SELECT gen_random_uuid()')
[[ $approval_ticket != "$candidate_ticket" ]]
approve() {
    local ticket=$1
    sql "$verified" -v installation_id="$installation" -v revision="$revision" \
        -v backup_id="$backup" -v sha256="$digest" -v verification_id="$verification" \
        -v instance_id="$final_instance" -v ticket_id="$ticket" -f internal/store/recovery/approve.sql
}
if approve "$candidate_ticket" >"$work/approval.log" 2>&1; then
    echo 'same-ticket recovery approval unexpectedly succeeded' >&2
    exit 1
fi
grep -Fq 'runtime remains fenced' "$work/approval.log"
approve "$approval_ticket"
[[ $(sql "$verified" -c "SELECT count(*) FROM privacy_backups WHERE backup_id = '$backup' AND sha256 = '$digest' AND captured_at = '$captured'") == 1 ]]
[[ $(sql "$verified" -c 'SELECT admitted FROM privacy_runtime_status') == t ]]
[[ $(sql "$verified" -c "SELECT count(*) FROM privacy_recovery_approvals WHERE ticket_id = '$approval_ticket'") == 1 ]]
[[ $(sql "$verified" -c "SELECT count(*) FROM privacy_upgrade_authorizations WHERE purpose = 'recovery' AND ticket_id = '$candidate_ticket'") == 1 ]]
echo 'Recovery upgrade restore drill passed'
