# Offline privacy reconciliation

Use this procedure for matching schemas 022 through 028, PostgreSQL 17, one Uatu installation in
`public`, and a complete logical backup. It requires the
[backup inventory](backup-inventory.md) and [ADR 0019](adr/0019-privacy-recovery.md).
Keep `UATU_ENABLE_DELETIONS` unset during recovery. Reconfirm the independent
authority, eligible recovery points and operator access before re-enabling
[staged deletion](../README.md#staged-deletion). Reconciliation never replays
destructive operations against an older backup.

## Fence, identify and verify

1. Stop API and worker replicas, schedulers and all other writers. Disable
   automatic restarts. Block service credentials and traffic to the recovery
   cluster. Maintain these external controls through verification and explicit
   operator approval. Drain existing connections and in-flight transactions.
2. Obtain an independently protected lossless source, such as a synchronous
   standby verified to include all acknowledged commits. Record the final
   `installation_id` and `revision` from `privacy_installation` on the fenced
   authority. Verify replication and backup inventory freshness separately;
   a matching revision alone cannot prove them. Keep this evidence outside
   the candidate. If the final point cannot be established, stay offline.
3. Verify the complete recovery chain, storage receipts, backup ID and
   `available` status on the authority. Compare `shasum -a 256` of the candidate
   with its registered digest **before** loading it. Never load an untrusted
   dump. Reject expired or destroyed objects. Preserve any held originals.
4. Capture a protected `pg_dump -Fc --no-privileges` of the fenced authority.
   Treat this temporary copy as restricted backup material, inventory it
   externally and securely dispose of it after verification. Do not use an
   asynchronous archive to fill unknown gaps.

For a pre-027 upgrade, follow the [authorization procedure](#operator-approval)
on isolated copies before staging. Verify each upgraded transfer archive
separately. Keep `BACKUP_ID` and `VERIFIED_CANDIDATE_SHA256` tied to the
original registered backup for both reconciliation and approval. Never reset
its capture time or expiration by registering an upgraded dump as a new root.

## Reconcile in isolation

Use a fresh disposable database owned by a dedicated recovery role. It must
have no untrusted users or extensions. Set `PGDATABASE` to this empty database
and use the normal secure PostgreSQL connection settings. Keep credentials
out of command lines. The following commands assume the only application
schema in each dump is `public`. Stop on every error. Inspect each archive
with `pg_restore -l`. If it includes `CREATE SCHEMA public`, omit creation
of the empty `public` schema before loading it (remove the default empty
schema only on a newly created, disposable database).

```sh
set -eu
pg_restore --exit-on-error --no-owner --no-privileges -d "$PGDATABASE" "$AUTHORITY_DUMP"
psql -X -v ON_ERROR_STOP=1 -c 'ALTER SCHEMA public RENAME TO uatu_authority; CREATE SCHEMA public;'
pg_restore --exit-on-error --no-owner --no-privileges -d "$PGDATABASE" "$CANDIDATE_DUMP"
psql -X -v ON_ERROR_STOP=1 \
  -v installation_id="$FINAL_INSTALLATION" -v revision="$FINAL_REVISION" \
  -v backup_id="$BACKUP_ID" -v sha256="$VERIFIED_CANDIDATE_SHA256" \
  -f internal/store/recovery/reconcile.sql
```

The script compares the current source and candidate, checks ledger continuity
and audit references, imports missing decisions and projects the latest holds
and suppression state under a transaction lock. Restored export bytes are
discarded, including those with previously authorized downloads. Affected
jobs and runs are canceled. Suppressed event links remain as historical
evidence. Like takedown, this hides current actions on affected raw events,
including shared ones. No raw payloads are rewritten.

Save the verification row **and successful COMMIT** in the recovery ticket
with operator, timestamps, source evidence and backup ID. Record failures
as well. A rollback leaves the candidate unsafe. After interruption, confirm
the source is still fenced, then rerun with identical inputs or restart in a
fresh database. Never edit decisions or bypass checks to make a restore pass.

## Before reopening

- Require a successful second run and the same final revision and suppression
  count. Verify current policies, held evidence, audit operations and inventory
  against the authority. Inspect `privacy_deletion_schedule` without starting
  deletion. No expired recovery point may be used.
- An unverified identity move, missing subject or unsupported post-backup
  erasure requires a new recovery point with the resolved mapping or completed
  erasure. Keep both old and new owners offline until resolved.
  Do not infer successful deletion from a tombstone alone. Inspect underlying
  records and held shared evidence. If shared contributions cannot be verified
  for surviving owners, keep the deployment closed.
- Never serve the staging database. Export **only** the reconciled `public`
  schema to a new fenced database. Reapply least-privilege grants, check
  schema and sequence state, and test roster, profile, project and job reads,
  download replay and normalization with isolated credentials. Check backups
  and replication are operational again. Recheck the final authority revision.
- Require recorded operator approval before switching traffic and restarting
  workers. Destroy temporary databases and files under the site's retention
  policy and retain receipts. Never discard the independent recovery source
  while it is needed for outstanding obligations.

## Operator approval

Keep all SQL files in `internal/store/recovery/` together. Approval reruns
the local suppression and erasure checks on the final database before
recording a receipt. It checks policy and hold state against the ledger,
redacted names, exports, job and event visibility, cleanup dispositions
and minimized commit contents. Allow time for full table scans. These
checks cannot detect every omission from a copy. Verify the archive digest
and independent authority separately. On failure, keep access blocked,
discard the damaged copy and investigate before repeating the transfer.

Schema 027 adds a second fence for complete `pg_dump` / `pg_restore`
copies. PostgreSQL refreshes `privacy_database_instance` during restore.
The generated UUID must match `privacy_runtime` for a runtime connection to
be admitted. Restarts retain the UUID. Never refresh this view on a live
installation. A staging database with a `uatu_authority` schema or pending
verification is always blocked. Keep all recovery tables and the materialized
view under operator ownership. Grant the runtime role only `SELECT` on
`privacy_runtime_status` for this check.

Migration 028 records the operator's upgrade authorization separately from
recovery approval. Before the first 027 enrollment of an existing database,
use one of these explicit commands:

```sh
# Only for a verified trusted live installation:
uatu migrate --authorization=live --ticket="$LIVE_UPGRADE_TICKET"

# For an isolated recovery copy; this leaves the runtime fenced:
uatu migrate --authorization=recovery --ticket="$RECOVERY_UPGRADE_TICKET"
```

Fresh installations and already enrolled databases use plain `uatu migrate`.
For a pre-027 recovery, apply the `recovery` authorization to both the isolated
candidate and the independent authority while both remain offline, then dump
and load them for reconciliation. Use the same upgrade ticket on both sides;
reconciliation requires matching installation, purpose and ticket receipts,
while their database instance IDs and timestamps may differ. Do not substitute
`live` authorization for a recovery copy. The ticket passed to `approve.sql`
below must differ from the upgrade ticket and must identify the final runtime
instance. Repeating `migrate` cannot renew or replace an authorization.

Physical backups, PITR, replica promotion, data-only loads and older binaries
can retain or ignore the binding. Keep those deployments fenced independently.
The check cannot drain active requests, attest to a standby's freshness or
replace network and credential isolation.

1. Record the **second committed** `verification_id` with `repeated = t`.
   Both runs must be on the same staging instance with identical recovery
   inputs and suppression count. After any failed check, keep the fence and
   repeat verification. Never use a prior ticket to reopen a different copy.
2. Export staging with `pg_dump -Fc --no-privileges --schema=public`.
   Record and verify the exact archive digest externally. Restore it with
   `pg_restore --exit-on-error --no-owner --no-privileges` into the new
   isolated final database. Keep service access disabled. Set `PGDATABASE`
   to that database. Record its `SELECT instance_id FROM
   public.privacy_database_instance` in the ticket. Verify the final copy,
   including the checks above, with restricted SQL access.
3. Independently reconfirm the original backup's eligibility, the authority
   head and the approved final instance. Supply the ticket UUID and verification
   ID from the operator's record. Use the original candidate digest here.

Use a distinct `$TICKET_ID` for the ADR 0019 approval; it must not be
`$RECOVERY_UPGRADE_TICKET`.

```sh
psql -X -v ON_ERROR_STOP=1 \
  -v installation_id="$FINAL_INSTALLATION" -v revision="$FINAL_REVISION" \
  -v backup_id="$BACKUP_ID" -v sha256="$VERIFIED_CANDIDATE_SHA256" \
  -v verification_id="$VERIFICATION_ID" -v instance_id="$FINAL_INSTANCE_ID" \
  -v ticket_id="$TICKET_ID" -f internal/store/recovery/approve.sql
```

4. Require a committed approval receipt and `SELECT admitted FROM
   public.privacy_runtime_status` returning true. Approval consumes the
   verification on this copy and records the operator's database login.
   Run isolated application checks before permitting traffic. Keep the
   installation offline if any check fails. A further logical restore of
   the approved database requires a new reconciliation and approval.

## Identity moves

Keep `identity_moves.sql` beside `reconcile.sql`. Run only the latter. With
matching schema 026, 027 or 028, recovery can apply a direct merge or split followed by
takedown of its target. The move receipt must identify every changed claim.
The authoritative superseded claim must match the backup, and the target's
initial ledger must reference both owners' claims and the affected events.
The original raw evidence must still match. A split-created target is
restored without a display name. Merges retire the source and transfer its
accounts, repositories and counts. Splits preserve unrelated assignments.

Recovery cancels collection work for both owners, revokes restored exports,
hides moved actions and queues a fresh identity normalization generation.
Before reopening, verify that old leases fail, the new owner remains hidden,
the merged source is retired or the split source retains its other identities,
and unrelated project contributions remain available. Check the pending
generation and allow normalization only after operator approval. Review
collection needs for an active split source before scheduling fresh work.

Keep the deployment offline for chains, overlapping moves, account conflicts,
ambiguous split aggregates, changed originals, missing evidence, failed or
pending normalization, or a move to an active target. Use a newer verified
recovery point. The procedure does not replay post-backup destructive batches.

To rehearse, use the same private PostgreSQL 17 socket and test database as
the [derived cleanup drill](#derived-cleanup-drill):

```sh
go test ./internal/store -count=1 -run '^TestIdentityMoveRestore$' -v
```

Each case dumps the database before the actual operation and again after
takedown with a hold. The drill rejects a damaged receipt and missing claim
history, interrupts replay, reconciles twice, then checks profile and project
reads, worker claims, export revocation, request replay and normalization.

## Disposable drill

Use a dedicated local PostgreSQL 17 cluster with `createdb` permission, a
private Unix socket, `psql`, `pg_dump`, `pg_restore`, `dropdb` and `shasum`.
Build the Uatu version containing migration 028. From the repository root:

```sh
UATU_DRILL_SOCKET=/absolute/path/to/private/socket-directory \
UATU_DRILL_BINARY=/absolute/path/to/uatu PGUSER=postgres \
  bash test/e2e/privacy_restore.sh
```

Run the ADR 0020 upgrade and recovery drill with the same environment:

```sh
UATU_DRILL_SOCKET=/absolute/path/to/private/socket-directory \
UATU_DRILL_BINARY=/absolute/path/to/uatu PGUSER=postgres \
  bash test/e2e/recovery_upgrade_restore.sh
```

The upgrade drill reconciles schema 026 before upgrade, then tests unauthorized
migration, recovery enrollment, rejection of the transfer digest and divergent
receipts, repeated reconciliation and distinct-ticket approval on a fresh
instance. It checks the original backup ID, digest and capture time after
approval. Go integration tests cover live enrollment.

The `privacy_restore.sh` drill dumps a synthetic
pre-existing deletion tombstone, advances the source with a takedown, hold
and redaction, restores the old dump and tests stale authority, missing
history, wrong digest, foreign installation, expiration, identity drift,
rollback and repeated reconciliation. It registers an expired root and copy,
a fully destroyed chain, and rejects both ineligible recovery points. Later
destruction receipts are replayed and checked across the whole chain. The
drill checks retained raw evidence, suppression, lease cancellation, artifact
removal and startup rejection in both modes. The identity move drill also
verifies approval on a fresh final
database and rejection of a subsequent copy. These drills do not test a real
deletion worker, failover freshness, or unsupported shared-record erasure.
Physical copies and older binaries still require external fencing.

## Derived cleanup drill

Schema 023 additionally checks that derived cleanup batches and event
dispositions match exactly on both sides. It rejects a backup from before
an erasure, or one that contains removed actions, links, profile names or collection state.
Use a newer verified recovery point if this check fails. Never clear the
dispositions to force a restore.

Use the same private PostgreSQL 17 socket and the `postgres` database for
both settings. This test creates a random test schema and a separate
disposable restore database. The drill does not require a running API.

```sh
export UATU_DRILL_SOCKET=/absolute/path/to/private/socket-directory
export PGUSER=postgres
export UATU_TEST_DATABASE_URL="postgres://postgres@/postgres?host=${UATU_DRILL_SOCKET}&sslmode=disable"
go test ./internal/store -count=1 -run '^TestDerivedCleanup' -v
```

The test exercises a hold and release, partial cleanup, replay, normalization,
and a real dump after derived cleanup. It reconciles twice, then injects a
canceled job to verify the candidate is rejected. Each of the four cleanup
drills repeats its fault on an isolated final copy, checks that approval
fails without consuming verification, and approves a separate clean copy.
The partial-hold case applies the same final-copy checks to raw erasure.
Separate cases exercise shared evidence under hold, ambiguous attribution
and transaction rollback.

## Staged deletion drill

With the same disposable environment as the derived cleanup drill, run:

```sh
go test ./internal/store -count=1 -run '^(TestStagedDeletion.*|TestAdvancePrivacyDeletion.*|TestRawErasureShared)$' -v
```

The private store function selects one stage per request from committed completion
receipts under the identity and person locks. It checks deadlines, pauses
between batches for a hold, rejects stale versions and stops for review
when any raw or audit batch lacks its prerequisite. Replaying an earlier key
after release or audit expiration must return the original result. The
shared case requires a fresh key after release. The completed audit case
goes through the same restore and final approval checks as the audit drill.
The audited operation drill also tests concurrent retries, rollback on receipt
failure and conflicts between deletion and observation keys. It checks that
`raw_complete` waits for audit minimization and `complete` waits for expiration.
The receipt retains only the operation ID and outcome.

Run `go test ./internal/server -count=1 -run '^TestDeletionAPIRestore$' -v`
with the same settings. This drill uses the authenticated HTTP handler in
process, a synthetic overdue takedown and a private PostgreSQL schema. It
checks a hold, release, revoked download, key conflicts and every batch
through audit expiration. Both reconciliation and approval must reject a
reintroduced profile name. On a separate approved copy it verifies old
receipts, person and organization reads, worker claims, export revocation
and suppression of re-normalization. The CI script runs both suites.

Both reconciliation and final approval verify stage order per person using
ledger revisions. Every raw or audit batch requires an earlier derived
completion. Audit minimization may precede raw completion, but expiration
requires an earlier raw completion. Hold changes can advance the policy
version between stages. If either check reports `invalid deletion stage order`,
keep the copy offline and obtain a verified recovery point with intact history.

## Raw erasure drill

With migration 024 and the same disposable cluster and environment:

```sh
go test ./internal/store -count=1 -run '^TestRawErasure' -v
```

The raw stage fences writers with table locks and removes up to 100 events,
accounts or identity keys per transaction, including dependent rows. Pages
prefer exclusive events. If a page contains both eligible and blocked shared
originals, only the eligible removals commit; a later all-blocked page returns
`review_required` without advancing to accounts, identity keys or `raw_complete`.
Each batch advances the installation revision. A final empty pass verifies exhaustion.
The drill covers rollback, replay, mixed pages with a held shared original,
shared evidence under hold, release, and
another contributor's collection page. It dumps exclusive, shared and
partially processed cases after erasure, reconciles twice and rejects a
reinserted original under a different UUID. Recovery requires matching batch
and removal records.

Restrict access to `privacy_raw_removals`: installation-scoped SHA-256
fingerprints permit matching and may identify guessed values. Keep this
history with the recovery authority. Never use a raw completion receipt as
proof of audit expiration or backup destruction. A retained shared original
blocks completion. Test the deployment's external fencing and recovery
authority separately; the disposable cluster cannot verify either.

## Shared commit drill

With migration 026 and the same disposable PostgreSQL environment:

```sh
go test ./internal/store -count=1 -run '^TestSharedCommit' -v
```

The raw stage checks the stored actors against the index, active assignments
and latest active generation before replacing a shared commit.
It requires one unambiguous author or co-author link per remaining person.
Holds, other pending takedowns, conflicting history, unfinished normalization
and unsupported event types block replacement. The existing all-owners-due
path still handles shared originals when no contributor remains.

Each new `minimal_commit` has a random ID, empty payload and actor list,
and one timeline action linked to the remaining contributor. It preserves
source, time and role while omitting repository and upstream identifiers.
`privacy_commit_versions` links each version to the original removal receipt.
Restrict this history like other recovery references. Normalization skips
these records. Each contributor's later takedown covers their own version.

The drill checks rollback, retries, holds, ambiguous attribution, timeline
reads and subsequent erasure. It restores a minimal version twice and
rejects reintroduced metadata. It repeats recovery after the remaining
contributor's erasure. Keep the deployment offline on a mismatch.

## Audit retention drill

With migration 025 and the same disposable cluster and environment:

```sh
go test ./internal/store -count=1 -run '^TestAuditRetention' -v
```

The drill processes up to 100 earlier operations plus its own receipt in
each transaction. It checks the latest version and hold between batches.
If the subject appears on either side of a merge or split, the drill processes
only that subject's single-person takedown, retention, redaction, deletion,
deletion check, export and download operations. It preserves the shared
receipt and all identity operations, including claims and renames that may
describe moved keys. The other person's records remain unchanged. An active
hold on the subject stops the sweep. Outstanding normalization or export
references to eligible operations block expiration.

`more` requests another page. A final `review_required` can mean that
independent records were processed while shared history remains. Inspect
`privacy_audit_dispositions` for the affected operation IDs. Never count
this result as completed erasure. Later operations require another sweep.

At the raw deadline the drill removes evidence, including reasons, and
released names linked to redaction operations. It fingerprints actor and
request identifiers until the audit deadline. Once raw erasure is complete
and the audit deadline passes, only the replay and recovery fields remain:
operation and person IDs, kind, normalizer version, key fingerprint, request
hash and safe result. Treat fingerprints and replay data as restricted.
The append-only batch history retains operation IDs and batch timestamps.

The drill verifies retries and conflicts after both stages, restores an
expired case twice, then reintroduces evidence and expects rejection.
Additional cases use split receipts in both directions with a hold on the
other person. They check the retained evidence and expired records together
through reconciliation and approval.
Reconciliation requires identical retention history and tombstones.
If they differ, keep the deployment offline and obtain a verified recovery
point containing the cleanup.
