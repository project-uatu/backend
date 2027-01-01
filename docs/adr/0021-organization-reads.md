# 0021: Organization activity and person/project relationships

Status: Proposed

Date: 2026-12-30

Issues: [#63](https://github.com/project-uatu/backend/issues/63) and
[#87](https://github.com/project-uatu/backend/issues/87)

Extends [ADR 0014](0014-combined-read-endpoints.md). Retains the visibility
rules of [ADR 0017](0017-identity-administration.md) and
[ADR 0018](0018-privacy-lifecycle.md).

## Context

The dashboard needs a timeline and a table of people by project. Summing
person totals counts shared events repeatedly. The project preview shows
only ten contributors, so a missing cell can also mean a person ranked
eleventh. Neither view tells the operator which periods collection covered.

## Alternatives

- Fetch every person and project page. Request counts grow with the roster,
  and the client lacks the event identities needed to remove duplicates.
- Compute both views in PostgreSQL on demand. This keeps visibility current
  but the cost of grouping and computing totals grows with recorded activity.
- Store summaries. This adds refresh work and risks stale results after
  identity changes and takedowns. Measure the queries first.

## Decision

Subject to maintainer acceptance, add two operator-authenticated GET routes,
timeline first. Organization means all visible people in this installation.
Use one consistent database snapshot per request and a bounded number of
queries independent of roster size. Never call a forge or schedule collection.

Both require RFC3339 `from` and `to` with `0 < to - from <= 366 days`.
Use `[from,to)` by event occurrence time. Optional `forge` and `kind` select
one supported forge hostname and one supported normalized event kind.
Reject invalid, empty, duplicate or unknown parameters with `400`.

Apply the current assignment and visibility checks from `/v1/projects`
before counting. Include only stored public activity. Exclude superseded
versions, retired merge sources and suppressed people. Count distinct current
normalized event IDs, regardless of roles or linked accounts. Never group
people by name. Independent minimized records remain independent; do not
attempt to reconstruct erased links.

### GET /v1/organization/activity

Require `bucket=day|week|month`. Use UTC calendar boundaries, Monday for
weeks and the first day for months. Clip both ends to the request. Return
all intersecting buckets in ascending order, at most 367, without pagination.
Each `data` item contains `start`, `end`, `count` and `coverage`.
`page.total` sums the counts, including events without a project.
`page.coverage` covers the whole interval. Return `200` with zero counts
even when there are no observations.

### Coverage

Report collection of the selected population, within each source's documented
limits. For each visible person with a current forge account, include its
history and commit sources on the selected forges that can produce the
requested kind. Determine expected sources from accounts and source
capabilities before looking for events or coverage rows. A missing scan must
never improve coverage. Project filtering does not establish repository
coverage. A person filter narrows the population to that person.

For each expected person and source, union overlapping complete intervals
and subtract recorded gaps. Intersect the resulting intervals across all
expected pairs. Return `from`, `to` and `status` for each requested window:

| Status | Meaning |
|---|---|
| `unavailable` | No applicable person/source pairs. |
| `unknown` | Pairs exist but no coverage observations overlap the window. |
| `complete` | Every pair covers the entire window without gaps. |
| `partial` | Any other observed case, including gaps alone or a missing source alongside a covered one. |

Include `recorded_through` only when continuous coverage for every pair
starts at `from`. Use the exclusive end of that common prefix, capped at
`to`. A later observation cannot bridge a hole. Count recorded events even
when coverage is unknown. A timeout returns `503`, never a coverage status.

### GET /v1/organization/relationships

Allow optional `person_id` (UUID) and exact `project` (requires `forge`),
separately or together. Return one row per visible person, forge and nonempty
project path with recorded activity. Each row contains `person_id`, optional
`display_name`, `forge`, `project`, `event_count` and `shared_event_count`.
The latter counts events linked to at least two distinct visible people
before applying `person_id`. Two people with separate events in the same
repository each have zero shared events. A shared event counts once in the
timeline and once in each participant's row.

Order by person UUID, then forge and project in byte order. Accept `limit`
from 1 to 100 (default 50). Return `page.total` as the matching row count
before pagination, `page.coverage` for the requested population and range,
and `page.next_cursor` only when more rows exist. Use an opaque keyset
`cursor` bound to the range and filters. Reject malformed or mismatched
cursors with `400`. Reapply access checks on every page. Return `200` with
`data: []` and total zero for absent or hidden matches. An exhausted cursor
returns an empty page with the full matching total.

## Consequences

Existing previews remain unchanged. Clients must label incomplete pages,
avoid inferring collaboration from co-contribution and account for changes
between requests. A zero count describes the records available to Uatu.
Responses use `no-store` and exclude identity keys, emails, messages, raw
payloads, private project names, upstream cursors and failure details.
Public sharing remains deferred to #77.

## Validation

- Publish the v1 schemas and README examples with each route. Test auth,
  bounds, offset conversion, clipped weeks and months, leap days, empty
  windows, gaps, repeated observations and missing scans.
- Verify linked accounts, identical names, multiple roles, shared events,
  takedown of one participant, re-normalization and identical paths across
  forges. Traverse a project with over 100 people, checking totals, filters,
  ties, cursor rejection and privacy after visibility changes.
- For #87, baseline existing person summaries and reuse ADR 0014's three
  fixture sizes with many projects. Measure full-range daily reads, first
  and later 100-row pages, filtered reads and totals including coverage.
  Record PostgreSQL settings, hardware, fixture distribution, query counts,
  `EXPLAIN (ANALYZE, BUFFERS)` and warm p95 over at least 30 runs per case.
  Target p95 below one second at 50 people/50,000 events and 500 people/one
  million events. Report the 5,000-person/ten-million-event stress result
  separately. Limit each new read to five seconds and test `503`.
- Try query and index improvements if targets are missed. Materialization
  requires a separate accepted ADR covering refresh and privacy invalidation.
