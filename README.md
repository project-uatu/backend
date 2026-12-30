# Uatu backend

Uatu is an open source contributor observer. It follows people, not projects,
and builds a history of their public open source activity across development
platforms.

This repository contains the Go backend. It collects activity from public
sources, stores it, and exposes it through an HTTP API. The frontend will live
in a separate repository.

Uatu collects public GitHub contribution history for tracked people, stores
raw records and normalized timeline actions in PostgreSQL, and serves
time-bounded history, source aggregates and collection coverage through a
private, operator-authenticated API. GitHub release coverage is limited to
known public repositories; the API does not claim complete account-wide
release history. GitHub serves only the first 10,000 releases of a repository,
so older releases in a larger repository are reported as a coverage gap.

GitLab.com and Codeberg are collected too. The person API takes an optional
`forge` (`github.com` by default, `gitlab.com` or `codeberg.org`), and
`POST /v1/persons/{id}/sync` accepts `?forge=`. Both forges identify accounts by
their numeric ID, store only public projects and repositories, and need no
token for public data. GitLab covers authored issues and merge requests, known
public projects' releases and recent approval events. Approval events that
GitLab hides (`403` or `404`) become a coverage gap; any other error, such as a
rejected token, fails the page and is retried. Codeberg is read from the
public activity feed (issues, pull requests, merges, reviews, releases) and its
heatmap as aggregate counts; history the feed no longer reaches is reported as a
coverage gap. Merge and review actions are attributed to the person who
performed them: a GitLab merge request merged by someone else is recorded as
opened only. Confidential GitLab issues and private projects are never stored.
A source limit that retrying cannot close, such as the Codeberg feed depth, stays
a visible coverage gap but does not make every later sync repeat the backfill.
A worker only claims jobs for the forges it has a connector for.

Codeberg feed entries and heatmap points are filtered locally by timestamp,
including the scan start and excluding its end. Incremental scans also reread
the preceding 24 hours. The cursor preserves the scan bounds across pages.

Collection pages are committed atomically. Actor identities are validated with
the source forge's normalization rules before persistence; malformed actors and
non-email actors scoped to another forge reject the page, while email actor keys
remain global.

Email matching trims surrounding whitespace, lowercases the domain and
preserves the local part. Repeating an assignment for the same person leaves
active normalization work intact. An address assigned to someone else returns
`409` across all forges.

A collection job stops being claimed once it reaches its attempt limit, ten by
default, and is marked failed. A GitHub repository that returns `404` is
recorded as a coverage gap and the scan continues.

Stored events from older releases whose actor identities cannot be validated are
not repaired automatically. Their normalization job is marked failed with
`legacy actor identity requires explicit remediation` and stays failed until an
operator corrects the stored actors and requeues it.

## Getting started

Use the released container image,
`ghcr.io/project-uatu/backend:latest`, to try Uatu without installing Go or
building the backend. Follow [Running with Docker](#running-with-docker) below.

GitHub logins allow only single internal hyphens between ASCII letters or
digits, up to 39 characters in total.

`collect octocat` resolves the immutable GitHub account ID, tracks the account,
and runs a resumable public-history backfill from the account's creation date.
The collector records authored issues and pull requests, reviews, releases in
known public repositories, verified non-merge commits on the default branch of
known public non-fork repositories, source-reported contribution counts and
search coverage gaps. Commit scans are bounded to 50 repositories and 20 pages
of 100 commits per repository by default; attribution uses linked forge
accounts, verified GitHub numeric noreply addresses or already assigned email
identities, never names alone. Verified `Co-authored-by` trailers are credited
separately on fetched commits; GitHub's author filter cannot discover commits
where the tracked person appears only as a co-author. Commit messages, names and
emails are not stored. Coverage gaps record repositories or ranges omitted by
those limits. Repeating the command reuses the person record and schedules
incremental scans with a seven-day overlap after a backfill reaches its terminal
page, including when permanent boundary gaps remain. A commit scan backfills
from the account's start when a repository in the current selection has not been
covered; repositories beyond the cap stay visible gaps without forcing repeated
backfills. Commit normalization jobs use
version 2, so workers that predate commit handlers never claim them. Deterministic
normalization failures, such as missing handlers or invalid payload schemas, are
marked failed immediately; transient database, lease and upstream failures retain
bounded retries, while lease loss remains a separate recovery path.

`GITHUB_TOKEN` is required for all `collect` modes: GitHub GraphQL requires
authentication for stable account refresh and contribution aggregates. Serving
stored data does not require a GitHub token, but does require `UATU_API_KEY`.
Repeating `collect` while work is queued or interrupted resumes its original
window and saved cursor.
Searches are restricted to public results. The collector verifies repository
visibility before emitting search events and never persists private repository
activity. `sslmode=disable` is for this
local-only database; use verified TLS for shared or production databases.

`collect` with no user arguments processes due queued event work once, and
`collect --loop` continuously polls for work. `UATU_USERS` can provide usernames
for a one-shot `collect`.

REST history pages use the requested size up to 100 for GitHub and 50 for
GitLab and Codeberg. Commit pages are capped at 100. Resuming keeps the saved
size so page offsets stay stable. A smaller budget than the saved size is
rejected; older cursors use the original connector maximum. GitHub GraphQL
aggregate queries retain their separate 100-item limits.

Known public repositories are retained across scans and their visibility is
rechecked before reuse. Review backfills search PRs created before the person's
account as well, since those PRs can receive later reviews.

Contribution counts are daily UTC observations derived from public-repository
GraphQL contributions, not whole-window totals assigned to one date. Private,
internal and restricted contributions are excluded. `daily_total` sums the
reported commits, issues, pull requests and reviews; it is not GitHub's profile
calendar total. Capped aggregate windows are split; unresolved daily caps are
recorded as coverage gaps. Repeated observations are retained, not additive.

After collection, use the logged person ID to query the timeline and source
metadata. `serve` requires `UATU_API_KEY`, a random secret of at least 32 bytes.
Keep it on a trusted server-side frontend/proxy; never embed it in browser code,
a URL or local storage. CORS is disabled unless exact origins are configured
with `UATU_CORS_ORIGINS`. It is not a substitute for authentication. The API
contract is documented in [OpenAPI](docs/openapi/v1.yaml).

Authenticated API operations have a ten-second deadline. Database work that
exceeds it returns `503`; shorter query and caller deadlines still apply.
Collector database operations have a 30-second budget, with two minutes for
page persistence and normalization batches. These limits apply separately
to each operation. Schema migrations have a 15-minute deadline.

`POST /v1/persons/{id}/sync` returns `409` when its `Idempotency-Key` is already
bound to a different job, or when different collection work is active for the
same person and forge. Repeating the same request returns the original job.
`POST /v1/persons/{id}/identity-claims` records proposed, rejected or conflict
evidence without changing current assignments. It requires an `Idempotency-Key`
and returns the original safe result on replay. Accepted claims require
`reviewed_by` and queue generation-aware re-normalization under ADR 0017.
`POST /v1/persons/{id}/rename` renames an existing source account by immutable
account ID, preserves the old login as an audited alias, and queues the same
generation-aware re-normalization. It also requires an `Idempotency-Key`.
`POST /v1/persons/{id}/split` moves selected identity keys to a new or existing
person without merging collection jobs or checkpoints, and queues generation-aware
re-normalization. It also requires an `Idempotency-Key`.
`POST /v1/persons/{id}/merge` soft-retires the source person into a target,
moves identities with conflict checks, preserves raw evidence, and queues a fresh
collection plan and generation-aware re-normalization. It also requires an
`Idempotency-Key`.

**[ADR 0017](docs/adr/0017-identity-administration.md) merge runbook.**
Verify both profiles and choose the surviving ID before merging. Save the
source ID, target ID and request key. After success, refresh directory and
target pickers from `GET /v1/persons`. List and search exclude retired
sources before pagination; `GET /v1/persons/{source}` returns `404`.
Use the target profile to check moved logins and, after normalization,
combined contributions. The source row remains for audit. If the response
was lost, repeat the original merge with the same key and body to recover
the result.

`POST /v1/persons/{id}/takedown` stops collection and hides current derived
associations while preserving raw evidence under the configured retention policy
and any legal hold. It requires an `Idempotency-Key` and a reason; retention
policy and legal-hold fields are optional. Taken-down people no longer appear
in the roster. Ordinary person reads, identifier updates and sync requests
return `404`. Replaying the original takedown returns the recorded result,
including after a legal hold expires. Unsupported methods return `405` with
an `Allow` header.

Migration 018 assigns the installation a UUID and backfills one privacy ledger
entry per existing takedown, ordered by takedown time and person ID. Migration
stops if a takedown lacks a unique audit operation. Allow time for the backfill:
it serializes with identity changes and event linking. Each new takedown records
policy version 1, its hold, and deadlines measured in 24-hour days from takedown
in the same transaction. Backup retention applies from backup creation.

Restrict access to the ledger and its linked claim and event IDs. These IDs
can identify historical owners after a merge or split. The local revision
cannot establish whether a backup contains all subsequent decisions. Keep
restores offline pending [reconciliation](docs/restore.md). The offline
procedure supports matching schema versions 022 through 028 and requires independent
evidence of the final revision. When upgrading a restore, retain the original
backup ID, digest and capture time through approval. Reconciliation and final
approval reject [out-of-order deletion batches](docs/restore.md#staged-deletion-drill).
Schemas 026 through 028 support [verified identity
moves](docs/restore.md#identity-moves) to a subsequently taken-down person.
Ambiguous histories require a newer recovery point.
This migration enables no automatic deletion.

After takedown, `GET /v1/persons/{id}/retention` returns the current version,
policy, UTC deadlines and any recorded `hold_until`. A hold applies until that
instant or explicit release. `POST` to the same path with a fresh
`Idempotency-Key`, a non-personal case reference in `reason` (stored in the
audit record), `expected_version` and exactly one change. Examples:

```json
{"expected_version":1,"reason":"case-42","hold_until":"2030-01-01T00:00:00Z"}
```
```json
{"expected_version":2,"reason":"case-42","policy":{"derived_days":30,"raw_days":120,"audit_days":365,"backup_days":35}}
```
```json
{"expected_version":3,"reason":"case-42","release_hold":true}
```

Each change returns `201` and increments the version. A retry with the same key
and body returns the original schedule (`200`). On `409`, read the current
schedule before retrying. Policy replacement preserves holds. Changing a hold
never resumes collection or restores a profile. Later ledger versions use the
same person's version 1 claim and event references.

**Deletion deadline checks (migration 021).** An operator scheduler can use
the read-only `privacy_deletion_schedule` view to find cases for review.
For example, start each sweep with the following query. For subsequent pages,
add `AND person_id > $1` using the last UUID returned. Restart at the beginning
on the next sweep so changes to earlier rows are picked up.

```sql
SELECT person_id, policy_version, derived_due, outcome
FROM privacy_deletion_schedule
WHERE outcome IN ('due', 'review_required')
ORDER BY person_id
LIMIT 100;
```

To record an observation, send an authenticated
`POST /v1/persons/{id}/deletion-checks` with a fresh `Idempotency-Key` and
`{"expected_version":1,"reason":"case-42"}` using the observed policy version.
Use a non-personal case reference. A new check returns `201`. Retrying the same
key and body returns `200` and the original observation, even after a policy
change. On `409`, verify the key and reload the current schedule. A missing
ledger version requires investigation.

- `early` or `held`: wait until `next_check_at` or a policy or hold change.
- `due`: the derived deadline has passed. Raw and audit deadlines never let
  a case skip this first stage.
- `review_required`: investigate state mismatches, unsupported stages or
  out-of-order deadlines before proceeding.

Checks record an audit operation only. A due deadline does not establish
that shared evidence can be erased.

### Staged deletion

**Off by default.** Before enabling irreversible cleanup, verify the
[backup inventory](docs/backup-inventory.md), independent recovery authority
and [restore procedure](docs/restore.md). Rehearse on a disposable cluster
with `bash test/e2e/privacy_ci.sh`. A backup predating a destructive batch
cannot be reconciled across that batch. Keep a lossless recovery source
and capture a new verified recovery point after cleanup.

Set `UATU_ENABLE_DELETIONS=true` on every `serve` replica and restart them.
Anyone with the operator bearer key can then advance deletion. Keep the key
on a trusted server. No worker runs automatically. Unset the flag and restart
to disable new requests; committed batches cannot be undone.

Send `POST /v1/persons/{id}/deletions` with the operator bearer token,
`Content-Type: application/json`, a fresh `Idempotency-Key` and
`{"expected_version":1,"reason":"case-42"}` using the current retention
version and a non-personal case reference. The server selects one batch.
It returns `201` with `data.operation_id` and `data.outcome`. After a timeout,
retry with the same key and body to recover the original receipt (`200` on
replay). Reusing a check key, changing the request or supplying a stale
version returns `409`. Reload the schedule and verify the key before proceeding.

| Outcome | Operator action |
|---|---|
| `more` | Continue with a fresh key, including any audit work due now. |
| `derived_complete` | Wait for `raw_due`, then submit a fresh key. |
| `raw_complete` | Audit evidence is minimized. Wait for `audit_due`. |
| `early` or `held` | Recheck the retention schedule or hold before retrying. |
| `review_required` | Stop and investigate. Eligible records may already have been processed. |
| `complete` | Eligible audit details have expired. Track backup destruction separately. |

Use the receipt and the current retention schedule to resume a case.
The non-destructive check reports `review_required` after derived completion
unless a hold is active. Restricted suppression records remain in place.

Migration 023 records derived cleanup batches and prevents normalization from
rebuilding removed actions. Each batch processes up to 100 raw event IDs,
collection records or profile names combined; one event can have multiple
normalized versions and roles. The opaque person ID remains for suppression.
Shared events retain the other contributors' links. Unresolved ownership
requires review. The original evidence, identities and audit history remain.
Policy replacement is blocked after cleanup starts. Hold changes remain
available. The operation commits one batch and its receipt together.

Migration 024 adds [raw erasure drills](docs/restore.md#raw-erasure-drill).
The raw stage removes eligible originals, source accounts and identity keys.
Collection skips events matching an erased source ID or normalized actor,
including matches on another contributor's scan. Suppression fingerprints
are restricted personal data. Holds protect shared originals. Bounded pages
prefer exclusive events; a page may commit eligible removals while leaving a
held shared original for review. Account and identity erasure waits until all
remaining event candidates are eligible. `review_required` never means
`raw_complete`.

Migration 025 adds an [audit retention drill](docs/restore.md#audit-retention-drill).
After derived cleanup, the raw deadline (default 90 days from takedown)
allows removal of free-text evidence and released held names. The audit stage
replaces operator, request and idempotency identifiers with fingerprints.
After raw cleanup and the audit deadline (default 365 days), it also clears
operator and request fingerprints and the audit timestamp. Restricted replay
tombstones preserve the original safe response and prevent key reuse.
For people with shared identity history, the audit stage processes independent
privacy operations and leaves identity records intact for review.
Allow time during migration for a unique index build on `identity_operations`.

Migration 026 adds a [shared commit drill](docs/restore.md#shared-commit-drill).
At the raw deadline, an unambiguously attributed shared commit can be
replaced with a separate minimal version for each active contributor. Their
timeline retains the source, time and role. Project names, URLs, commit
hashes, titles and actor keys are omitted, so these entries do not appear
in project listings. The raw stage erases the original in the same transaction.
Other shared event types with active contributors still require review.

**Private export procedure (migration 019).** Use the operator bearer credential
on both requests. Verify the recipient and purpose before creating an export.

1. `POST /v1/persons/{id}/exports` with `Content-Type: application/json` and
   a fresh `Idempotency-Key`. Use non-personal audit references. Example:

   ```json
   {"purpose":"case-42","recipient":"privacy-team","format":"csv","from":"2026-01-01T00:00:00Z","to":"2026-02-01T00:00:00Z"}
   ```

   Choose `json` or `csv`. The interval includes `from`, excludes `to` and
   spans at most 366 days. On `413`, narrow it. The limit is 10,000 rows
   and 1 MiB. Each row counts distinct current events by UTC date, source
   (forge provider) and event kind. Unknown labels become `other`. Multiple
   roles on one event count once. No profiles, raw identities, payloads,
   project names, titles or links are exported.
2. Use `data.export_id` from the receipt to
   `POST /v1/persons/{id}/exports/{export_id}/downloads` with an empty body
   and a different `Idempotency-Key`. Verify the downloaded file's SHA-256
   against `data.sha256`. Deliver it only through an approved private channel.
   The recipient reference is audit metadata; it grants no API access.
3. Retry each request with its original key. Creation replay returns the
   original receipt. Download replay checks availability again. Downloads
   return `404` after 24 hours or takedown. Takedown removes stored files;
   each new export also removes up to 100 expired files. On idle installations,
   expired bytes can remain in PostgreSQL until cleanup. Schedule
   `DELETE FROM privacy_exports WHERE expires_at <= now()` as database
   maintenance if needed. Audit records remain. Restrict downloaded copies
   separately and remove them when their approved purpose ends.

**Redaction (migration 020).** Send an authenticated
`POST /v1/persons/{id}/redactions` with a new `Idempotency-Key` and a JSON
body such as `{"reason":"case-42"}`. Use a non-personal case reference in
the audit record. Check `data.operation_id` and `data.revoked_exports`.
The operation clears the display name from the profile, directory, jobs and
project previews and removes stored exports for that person. Retries return
the original result without removing newer exports. Previously downloaded
copies require separate handling. Collection continues unless taken down.
Raw payloads, identity assignments and source logins are unchanged.

Under an active legal hold, the original name is retained separately in
`privacy_held_names`. Restrict database access to this table and its backups.
Hold release alone does not erase this evidence.
Use `privacy_revisions` for the combined installation history of takedowns,
retention changes and redactions. Reconcile redactions before reopening a
restore, including those for people without a takedown.

On interruption or termination, `serve` allows up to 10 seconds for in-flight
HTTP requests to finish. If that deadline expires or graceful shutdown otherwise
fails, remaining connections are closed, active handlers are awaited, and the
server goroutine is awaited before the database is closed. Requests still in
flight after the deadline may be interrupted.

`GET /v1/persons` accepts `include=sources,project_count` to add each person's
source coverage and all-time project count to the list. Older releases reject
the parameter, so finish a rolling update before clients depend on it.

`GET /v1/projects` lists projects across all tracked people, with event totals
and each project's ten most active contributors. `GET /v1/projects/contributors`
returns the complete list for one `forge` and `project`. Both are computed from
stored events on each request and return `503` after five seconds.

The project list reads every stored event link, so its cost grows with history.
With 500 people and one million events, 95% of requests for 100 projects took
under 0.75 seconds on PostgreSQL 17 with default settings. That needs two free
parallel workers; without them the same request takes about two seconds. With
ten million events the list exceeds the time limit and returns `503`.

`GET /v1/jobs` shows how far collection has come. It returns the latest job of
each person, forge and source, with running, queued and failed jobs first, and
`totals` per status. `person_id` limits it to one person, including the commit
scan that follows a history scan, and `status` filters the items. Each job has
`scan_mode`, and a queued job that cannot run yet has `next_attempt_at` and,
when known, `waiting_for` (`retry` or `rate_limit`). `progress` has a `stage`
(`account`, `contributions`, `releases`, `contribution_counts` or `commits`);
commit scans add `completed` and `total` repositories, history scans report no
numbers because they discover work as they go. `updated_at` changes with every
saved page. The list never returns cursors, error texts or repository names, so
a failed job shows that it failed, not why; the reason is in the worker logs.
It cannot show whether a collector is running: a queued job that never starts
looks like a busy queue.

The job list reads a few index entries per source, not every stored job. With
500 people, six sources each and 600,000 stored jobs, 95% of requests took
under 2 ms for one person and under 40 ms for an organization page of 100 on
PostgreSQL 17 with default settings. With 5,000 people and six million jobs
they took about 3 ms and under 0.5 seconds. It returns `503` after five seconds.
Migration `013` adds the columns and the index. Collection and API reads wait
while it runs: about 0.3 seconds for 600,000 jobs and 2.5 seconds for six
million. Collectors from an earlier release leave the new columns empty, so
their jobs show no `progress` or `waiting_for`.

`from` and `to` are required RFC3339 timestamps for activity, coverage and
counts; activity uses the half-open range `[from,to)`, with a default page size
of 100 and maximum 500. Requests require a bearer token:

```sh
export UATU_API_KEY="$(openssl rand -hex 32)"
curl -X POST 'http://localhost:3000/v1/persons' \
  -H "Authorization: Bearer $UATU_API_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"login":"octocat","display_name":"Octocat"}'
curl -H "Authorization: Bearer $UATU_API_KEY" \
  'http://localhost:3000/v1/persons/<person-id>/activity?from=2020-01-01T00:00:00Z&to=2021-01-01T00:00:00Z'
curl -H "Authorization: Bearer $UATU_API_KEY" \
  'http://localhost:3000/v1/persons/<person-id>/coverage?from=2020-01-01T00:00:00Z&to=2021-01-01T00:00:00Z'
curl -H "Authorization: Bearer $UATU_API_KEY" \
  'http://localhost:3000/v1/persons/<person-id>/counts?from=2020-01-01T00:00:00Z&to=2021-01-01T00:00:00Z'
```

| Variable | Default | Purpose |
|---|---|---|
| `UATU_DATABASE_URL` | Required | PostgreSQL connection URL |
| `UATU_DB_SSLMODE` | `verify-full` | TLS mode if the URL omits `sslmode` |
| `UATU_DB_MIN_CONNS` | `0` | Minimum connections in the pool |
| `UATU_DB_MAX_CONNS` | `10` | Maximum connections in the pool |
| `UATU_DB_CONNECT_TIMEOUT` | `5s` | Timeout when opening a database connection |
| `UATU_ADDR` | `:3000` | HTTP listen address |
| `UATU_HEALTH_ADDR` | `:3001` | `collect --loop` health listener address |
| `UATU_API_KEY` | Required for `serve` | Operator bearer key; at least 32 bytes |
| `UATU_ENABLE_DELETIONS` | `false` | Set exactly `true` to allow authenticated staged deletion in `serve` |
| `UATU_CORS_ORIGINS` | Empty | Comma-separated exact HTTP(S) origins allowed by browser clients |
| `UATU_USERS` | | Comma-separated GitHub users to track and collect |
| `GITHUB_TOKEN` | Required for `collect` when GitHub is enabled | GitHub API token for identity refresh and public contribution counts |
| `GITLAB_TOKEN` | Optional | Read-only GitLab.com token for `collect`; raises rate limits, never stored or logged |
| `CODEBERG_TOKEN` | Optional | Read-only Codeberg token for `collect`; raises rate limits, never stored or logged |
| `UATU_COMMIT_MAX_REPOS` | `50` | Maximum known repositories scanned per person and forge (1–1000) |
| `UATU_COMMIT_MAX_PAGES` | `20` | Maximum pages of 100 commits scanned per repository (1–1000) |
| `UATU_FORGES` | All | Comma-separated enabled forges: `github.com`, `gitlab.com`, `codeberg.org` |

Forge tokens are sent only to the configured forge API host. `collect` follows
redirects within that host and treats a redirect to any other host, or from
HTTPS to HTTP, as a failed request.

Migration `007` renames the GitHub-named tables to `source_accounts` and
`known_repositories` and keeps updatable views under the old names so the
previous release keeps working during a rolling update. Do not create GitLab or
Codeberg work until every replica runs this release; the previous release has no
connector for those sources. A later release drops the views.

Migration `009` rebuilds one key and adds two indexes for the project list.
Collection and API reads wait while it runs: about one second for one million
events.

Coverage gap reasons never name a repository, so a repository that later became
private is not exposed through `gap_reason`; the number of gaps still shows how
many repositories were skipped. Migrations `010` and `011` remove repository
names from reasons stored by earlier releases. A replica still running the previous
release during a rolling update can record a named reason until it is replaced.

A repository whose commit listing keeps returning `500`, `502`, `503` or `504`
does not stop the scan. After two retries the collector checks, as a request of
its own, that the repository itself still answers. If it does, the collector
halves the date range, and repeats the check before each further halving, until
the forge can serve it. A range of 30 days or less is retried twice and checked
again before it becomes a coverage gap. If the
check fails, the forge is treated as down: the job retries as before and no gap
is written. This only covers outages the repository endpoint shows; if commit
listings alone fail for every repository, gaps are written. A repository that
has been removed, made private or turned into a fork in the meantime is skipped
like any other unavailable one. All of these requests, and any other failed
request for the repository, count against `UATU_COMMIT_MAX_PAGES`. Each retry
uses one of the job's attempts. On its last attempt a job no longer retries a
failing listing: it goes straight to the repository check, so such failures
cannot fail the job, but ranges may then become gaps without a retry.

Whenever a scan skips or narrows a repository, the worker logs the repository,
HTTP status and date range at warning level, so restrict access to worker logs
accordingly. Migration `012` adds the per-cursor failure counts this relies on.
A collector from an earlier release rejects the cursor of a narrowed repository
and retries the job, so replace all collectors promptly when upgrading.

`serve` and `collect` do not change the database schema. Run `uatu migrate`
once before starting or upgrading them; they refuse to start against a schema
that lacks a migration they need. Concurrent `migrate` runs are serialized by a
database lock.

**Recovery fence (migrations 027–028).** Upgrade only a trusted, live installation.
PostgreSQL regenerates the database instance ID on a full logical restore.
`serve` and `collect` check `privacy_runtime_status` at startup and on each
pool checkout, adding one database query per checkout. An existing database
upgrading to 027 needs a one-time operator receipt:

```sh
uatu migrate --authorization=live --ticket="$LIVE_UPGRADE_TICKET"
```

For a recovery copy, use `--authorization=recovery` instead. That migration
leaves the runtime fenced until [reconciliation and operator approval](docs/restore.md#operator-approval)
with a different ticket and the final instance. Fresh installations and already
enrolled databases use plain `uatu migrate`; repeating `migrate` does not renew
authorization. Approval rechecks suppression and erasure on the final copy.
Grant the application role `SELECT` on the status view. Reserve ownership
and recovery writes for the migration and recovery roles. Keep external
fencing for all restores, especially physical copies, earlier schemas and
old replicas that cannot enforce this check.

Run `docker run --rm ghcr.io/project-uatu/backend:latest help` to see the
available commands.

## Running with Docker

Each release publishes an image for `linux/amd64` and `linux/arm64` to
`ghcr.io/project-uatu/backend`, tagged with the version (for example `0.1.0`),
the minor version (`0.1`) and `latest`. The examples use `latest` to run the
most recent release. You need Docker and a GitHub token; no source
checkout, Go installation or local image build is required.

Anonymous pulls require the container package to be public. If `docker pull`
returns `unauthorized` or `denied`, the repository owner must make the package
public as described in [the release process](docs/release-process.md#container-image),
or you must authenticate to GHCR with an account that has package access.

```sh
export GITHUB_TOKEN='<your-token>'
export UATU_API_KEY="$(openssl rand -hex 32)"
export UATU_IMAGE=ghcr.io/project-uatu/backend:latest
docker pull "$UATU_IMAGE"
docker network create uatu
docker run -d --name uatu-postgres --network uatu \
  -e POSTGRES_USER=uatu -e POSTGRES_PASSWORD=local-only -e POSTGRES_DB=uatu \
  postgres:17
docker run --rm --network uatu -e UATU_DATABASE_URL='postgres://uatu:local-only@uatu-postgres:5432/uatu?sslmode=disable' \
  "$UATU_IMAGE" migrate
docker run --rm --network uatu -e UATU_DATABASE_URL='postgres://uatu:local-only@uatu-postgres:5432/uatu?sslmode=disable' \
  -e GITHUB_TOKEN "$UATU_IMAGE" collect octocat
docker run --rm --network uatu -p 3000:3000 -e UATU_API_KEY \
  -e UATU_DATABASE_URL='postgres://uatu:local-only@uatu-postgres:5432/uatu?sslmode=disable' "$UATU_IMAGE" serve
```

The image contains a static binary and runs as a non-root user. PostgreSQL is
separate from the application container; configure a durable database for
anything beyond local testing.

## Kubernetes runtime contract

The Helm chart lives in a separate repository
([ADR 0008](docs/adr/0008-kubernetes-delivery-contract.md)). This repository
defines the contract it relies on:

- **Commands:** API `serve`, worker `collect --loop`, and a one-shot `migrate`
  run as a pre-install/pre-upgrade Job before the other workloads. Migrations
  must stay compatible with the previous release while a rolling update runs.
- **Probes:** `GET /healthz` (liveness; never checks the database) and
  `GET /readyz` (readiness; checks the database and schema) on `UATU_ADDR` for
  the API and on `UATU_HEALTH_ADDR` for the worker.
- **Configuration:** environment only. Put `UATU_DATABASE_URL`,
  `UATU_API_KEY` (API) and `GITHUB_TOKEN` (worker) in Secrets. Keep replicas x
  `UATU_DB_MAX_CONNS` below the database's `max_connections`.
- **Container:** numeric non-root user 65532, read-only root filesystem, no
  capabilities. Give API pods a short `preStop` sleep (about five seconds) so
  endpoints are removed before the listener stops.
- **Databases:** use the external PostgreSQL when configured and a provisioned
  one otherwise, never falling back from a failing external database. A
  provisioned single instance is not highly available; use a managed database
  for HA. Back up and restore PostgreSQL itself (for example `pg_dump -Fc` and
  `pg_restore`). Follow the [backup inventory procedure](docs/backup-inventory.md)
  for expiry, destruction receipts and restore eligibility. Workers retry through database outages and leases recover
  interrupted work.

`test/e2e/run.sh` exercises this contract with plain manifests on a dedicated,
throwaway three-node cluster. It automatically prefers a usable kind/Docker
setup and falls back to Apple Containers; set `PROVIDER=kind` or
`PROVIDER=apple-container` to override detection. Existing clusters are left
untouched and reported as a warning. A name collision fails rather than reusing
a cluster. The script deletes only the cluster it created, unless `KEEP=1` is
set, and uses a temporary kubeconfig so your current context is not changed.

Apple Containers 1.8.0 or later defaults to 2 CPUs and 3 GiB of memory per
node. Override `APPLE_CPUS`, `APPLE_MEMORY`, or the pinned `APPLE_NODE_IMAGE`
when needed.
Its cluster uses `--shared-image-store` to run locally built images without a
registry; use this only on disposable clusters because root on a node can read
the host's local images. Apple builds use `--progress plain` as a workaround
for the quiet-mode hang in apple/container#2387. If a script-created cluster
has no default
StorageClass, the script installs a pinned local-path provisioner. Kind
normally provides this already.

To target an existing cluster instead, use
`CONTEXT=<context> IMAGE=<pullable image> test/e2e/run.sh`. It needs at least
two nodes and a default StorageClass; the script does not build an image or
install cluster-wide storage for an existing context.

The suite covers spread across nodes, hardened security contexts, serialized
migrations, migration-before-start, rolling update and pod termination, worker
crash, database outage, connection limits, backup/restore, both database modes
and no fallback. Lease expiry and stale-token writes are covered by the
PostgreSQL integration tests (`UATU_TEST_DATABASE_URL`). Provider setup and
cleanup have offline tests in `test/e2e/providers_test.sh`.

## Development

Running from source requires Go 1.26 or later and a PostgreSQL database.
For a local development database:

```sh
docker run --rm --name uatu-postgres \
  -e POSTGRES_USER=uatu \
  -e POSTGRES_PASSWORD=local-only \
  -e POSTGRES_DB=uatu \
  -p 5432:5432 postgres:17
```

In another terminal, configure the database URL and run the collector and API
from your source checkout:

```sh
export UATU_DATABASE_URL='postgres://uatu:local-only@localhost:5432/uatu?sslmode=disable'
export GITHUB_TOKEN='<your-token>'
export UATU_API_KEY="$(openssl rand -hex 32)"
go run ./cmd/uatu migrate
go run ./cmd/uatu collect octocat
go run ./cmd/uatu serve
```

For local image development, build with `docker build -t uatu:dev .` and use
`uatu:dev` instead of the released image. Local builds are not needed to test a
release.

Before submitting code changes, run:

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

Store integration tests run against an isolated PostgreSQL database when
`UATU_TEST_DATABASE_URL` is set; otherwise they are skipped. Never point the
test variable at a development or production database. To run the CI race
suite and [restore drills](docs/restore.md#disposable-drill) locally, put
PostgreSQL 17 server and client binaries and `shasum` on `PATH` and run
`bash test/e2e/privacy_ci.sh` as a non-root user. It creates a temporary
cluster on a private Unix socket and removes it on exit.

## License and contributing

Uatu is licensed under the [Apache License 2.0](LICENSE), the license used by
CNCF and Linux Foundation projects. Contributions are accepted under the
[Developer Certificate of Origin](https://developercertificate.org/): sign off
every commit with `git commit -s`; see [CONTRIBUTING.md](CONTRIBUTING.md). Commits are also expected to be signed and to
follow lowercase conventional commits. New Go files start with
`// SPDX-License-Identifier: Apache-2.0`.

## Learn more

- [Implementation plan](docs/plan.md)
- [Architecture decision records](docs/adr/README.md)
- [CI and release process](docs/release-process.md)
- [GitHub issues](https://github.com/project-uatu/backend/issues)
