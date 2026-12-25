# 0016: Collection progress in the API

Status: Proposed

Date: 2026-12-25

Issue: [#55](https://github.com/project-uatu/backend/issues/55)

Prerequisites: accepted ADRs [0005](0005-resumable-collection.md),
[0007](0007-versioned-person-api.md), [0010](0010-commit-history.md) and
[0014](0014-combined-read-endpoints.md).

## Context

A client can read a collection job only by its ID (`GET /v1/jobs/{id}`). It
learns the ID of the job it created and loses it when the user leaves the page.
The commit scan is a second job, queued when the history job completes, and no
endpoint returns its ID. So the dashboard cannot show whether a person's
collection is waiting, running, retrying or failed, and failed scans are only
visible in the database.

What the stored data can and cannot say today:

- A job row has a status, attempts and timestamps. `updated_at` already changes
  with every saved page.
- A waiting job has a time before which it will not run, but a retry and an
  empty rate limit store the same value in the same columns. They cannot be
  told apart.
- Position is only in the cursor. History cursors contain repository names, and
  gap reasons were redacted for the same reason (#48, #51), so cursors must not
  leave the backend. The API process also cannot interpret a commit cursor
  correctly, because the repository cap is collector configuration.
- The commit job is queued in the same transaction that completes the history
  job, so stored state never shows a person as finished between the two.

Constraints from ADR 0007: changes within `/v1` are additive, responses are
bounded, and reads never call upstream services.

## Alternatives

| Option | Benefit | Cost |
|---|---|---|
| List the latest job per person, forge and source; the collector stores progress on the job (chosen) | One request for a profile or a status page; progress is defined by the code that knows it | New columns on `jobs`, a new index, a new connector contract |
| Derive progress from the cursor in the API | No schema change | The API must parse every connector's cursor and know collector limits; risks leaking repository names |
| Return every job, newest first | Simple query | A profile needs many pages once incremental scans pile up; the client must find the latest itself |
| Add job state to the `sources` of the person endpoints | No new route | No organization view; mixes coverage, which is about data, with jobs, which are about work |
| Push updates (SSE or WebSocket) | No polling | Long-lived connections and new failure modes for a small audience; polling a cheap endpoint is enough |

## Decision

Proposed for maintainer acceptance.

### `GET /v1/jobs`

Read-only, requires the operator key.

| Parameter | Rule |
|---|---|
| `person_id` | Optional UUID. An unknown person returns `404` |
| `status` | Optional, one of `queued`, `running`, `succeeded`, `failed`, `canceled` |
| `limit` | 1 to 100, default 50 |
| `cursor` | Opaque keyset cursor bound to `person_id` and `status` |

The list has at most one item per person, forge and source: the queued or
running job if there is one, otherwise the most recently created job. Older
jobs are not listed.

Items are ordered running, queued, failed, then the rest, and within each group
by `updated_at` descending and job ID. Jobs change while collection runs, so an
item can move, repeat or be missed between pages.

The response also contains `totals`: the number of listed jobs per status for
the same `person_id`, ignoring `status` and the page. A status with no jobs is
reported as `0`.

### Job fields

`GET /v1/jobs/{id}` returns the same fields, so the change to it is additive.

| Field | Meaning |
|---|---|
| Existing fields | `id`, `person_id`, `source`, `status`, `attempts`, `max_attempts`, `created_at`, `updated_at`, as today |
| `forge` | Forge hostname, as in the project list |
| `display_name` | The person's display name; omitted when empty |
| `scan_mode` | `backfill` or `incremental` |
| `waiting_for` | `retry` or `rate_limit`, only for a queued job that cannot run yet |
| `next_attempt_at` | When that job can run again; present with `waiting_for` |
| `progress` | See below; omitted when the collector has not reported any |

A queued job without `waiting_for` is due and waiting for a collector.

`last_error`, cursors, lease details and repository names are never returned.
A failed job therefore shows that it failed and when, not why.

### Progress

Connectors report progress with each page, and the collector stores it on the
job in the transaction that saves the page.

- `stage` is a short, stable name from a documented list:
  `account`, `contributions`, `releases`, `contribution_counts` for history
  scans and `commits` for commit scans.
- `completed` and `total` are present only together, and only when the total is
  known and cannot shrink. Commit scans report repositories finished and
  repositories selected for the scan. History scans report a stage only.
- Progress describes the current attempt's position, not the amount of data. A
  finished job keeps its last progress.

### Waiting reason

Add `jobs.wait_reason`. The collector sets it to `retry` when it releases a job
after a failed fetch, and to `rate_limit` when it defers a job because a quota
is empty or the forge asked for a pause. Claiming the job clears it.

### Storage and performance

- Add `jobs.progress_stage`, `jobs.progress_completed`, `jobs.progress_total`
  and `jobs.wait_reason`.
- Add an index on `(person_id, forge_instance_id, source_key, created_at DESC)`
  so the latest job of each source is found without reading older jobs.
- Measure with synthetic data: 500 people, six sources each and 200 finished
  jobs per source (600,000 rows), and 5,000 people with the same shape. Targets
  at the first size, 95th percentile: 50 ms for one person, one second for an
  organization page of 100 including totals.
- Limit each list query to five seconds and return `503` when it is exceeded,
  as the project list does.
- If the organization list misses the target, a stored "latest job" marker
  needs another accepted ADR. The response would not change.

## Consequences

- The dashboard can show every source of a person, including the commit scan
  it did not start, with one request that is cheap enough to repeat every few
  seconds.
- Operators see failed and waiting jobs without database access. They still do
  not see the reason for a failure through the API; that stays in the database
  and the logs.
- A failed job stays listed until a newer job for the same source exists.
- The list cannot show that no collector is running: a queued job that never
  starts looks like a busy queue. That is left to a later change.
- Connectors get a new, optional part in their page report. Connectors that
  report nothing keep working and their jobs have no `progress`.
- During a rolling update, a collector from the previous release writes no
  progress and no waiting reason. Its jobs show a status only, and a job it
  released shows as queued without `waiting_for` until its time has passed.
- Jobs finished before the upgrade have no progress.
- Schema: four columns and one index on `jobs`. No data is rewritten.
- The response exposes how many repositories a commit scan selected. It does
  not name them.

## Validation

- One request with `person_id` returns every source of that person, including
  a commit scan the client did not create.
- Completing a history job and queueing its commit scan are visible together:
  no read finds the history job finished without the commit job.
- Queued, running, waiting for a retry, waiting for a rate limit, failed and
  succeeded jobs are distinguishable, and `next_attempt_at` matches the time
  the collector will claim the job.
- Commit scans report `completed` and `total` that never exceed the selected
  repositories; history scans report a stage and no numbers.
- `updated_at` advances with every saved page.
- The response never contains a cursor, `last_error` or a repository name,
  including for jobs whose cursor holds repository names.
- Only the latest job per person, forge and source is listed; totals match the
  unfiltered list.
- Invalid parameters, an unknown person, missing credentials, cursor reuse with
  different parameters and the query time limit are tested.
- The measurement is recorded in the README with the largest size that meets
  the targets.
- The OpenAPI document describes the new route and fields.
