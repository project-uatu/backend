#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run the race suite and restore drills against one private, temporary cluster.
set -euo pipefail
cd "$(dirname "$0")/../.."
unset PGSERVICE PGHOSTADDR PGOPTIONS
export PGUSER=postgres PGDATABASE=postgres PGPORT=5432
work=$(mktemp -d "${TMPDIR:-/tmp}/uatu.XXXXXXXX")
cleanup() {
    if [[ -f "$work/db/postmaster.pid" ]]; then
        pg_ctl -D "$work/db" -m fast -w stop || return 1
    fi
    rm -rf "$work"
}
trap cleanup EXIT

# pg_ctl passes server options through a shell. The socket path also goes
# into a connection URL, so accept only simple absolute paths.
[[ $work =~ ^/[a-zA-Z0-9_./-]+$ ]]
export PGHOST="$work" UATU_DRILL_SOCKET="$work" UATU_DRILL_BINARY="$work/uatu"
export UATU_TEST_DATABASE_URL="postgres://postgres@/postgres?host=$work&sslmode=disable"
go build -o "$UATU_DRILL_BINARY" ./cmd/uatu
initdb -D "$work/db" -U postgres --auth-local=trust --auth-host=reject --locale=C -E UTF8
[[ $(cat "$work/db/PG_VERSION") == 17 ]]
pg_ctl -D "$work/db" -l "$work/server.log" -o "-k $work -h ''" -w start

# Store tests also run the upgrade, identity move and staged cleanup drills.
go test -race -count=1 ./...
bash test/e2e/privacy_restore.sh
