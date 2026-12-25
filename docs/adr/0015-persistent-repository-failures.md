# 0015: Persistent upstream failures for one repository

Status: Accepted

Date: 2026-12-25

Decision authority: Accepted by the maintainer on 2026-12-25.

Issue: [#46](https://github.com/project-uatu/backend/issues/46)

Prerequisites: [ADR 0005](0005-resumable-collection.md),
[ADR 0010](0010-commit-history.md), [ADR 0012](0012-collector-failure-semantics.md).

## Context

A commit scan reads the person's known repositories one after another. ADR 0010
turns a repository the host refuses to serve (404, 409, 451) into a coverage
gap and moves on. Every other error is returned, and the runner retries the job
at the same cursor.

Issue #46 shows a case this does not cover. GitHub answered `500` on every
attempt to list one large repository's commits over a nine-year range. The job
retried the same page until its attempts ran out, and the repositories after it
were never scanned. Shorter date ranges for the same repository succeeded, and
other endpoints for it kept working.

Three facts constrain the fix:

- A connector cannot tell a brief outage from a permanent failure. It is not
  told how often the current page has already failed.
- Attempts are counted per claim for the whole job. The current implementation
  does not restore them when pages succeed, so each retry spent on one
  repository is taken from the job's total, ten by default (ADR 0012).
- Gap reasons are returned by the API and must not name a repository. Operators
  still need to find out which repository was skipped.

## Alternatives

| Option | Benefit | Cost |
|---|---|---|
| Record a gap on the first `5xx` | Simplest; never blocks | A forge outage writes false gaps for every repository |
| Keep retrying; skip nothing | No false gaps | One repository blocks the rest of the scan, as today |
| Always scan in fixed yearly windows | Stateless; avoids long ranges | Multiplies requests for every repository and person against the host quota |
| Request smaller pages | No new state | Tested in #46: `per_page=10` still returned `500` |
| Retry first, then narrow the date range, then record a gap | Reads what the host can serve; bounded | New cursor state and three new job columns |

## Decision

This extends the gap rule in ADR 0010; the rest of ADR 0010 is unchanged.

### Scope

The rule applies to listing commits for one repository in the GitHub, GitLab
and Forgejo commit connectors, and to the statuses `500`, `502`, `503` and
`504`. Person-history connectors are out of scope.

### Counting failures at one cursor

- Add `jobs.cursor_failures`, `jobs.cursor_failed_fetches` and
  `jobs.cursor_failures_at`. The first is the number of consecutive fetches at
  one cursor that failed with a status from Scope on a commit listing. The
  second counts every failed fetch at that cursor, whatever the cause, and is
  only used for the page budget. The third identifies the cursor both counts
  belong to, so they lapse whenever the cursor changes, also when a collector
  from an earlier release advances it.
- Any other failed fetch at that cursor, such as a rate limit, a transport
  error or an invalid response, resets `cursor_failures` to zero.
- Pass both counts to connectors in the page request, together with whether
  the job is on its last attempt.

### One request per page

Every step below is one upstream request with its own quota reservation, as
ADR 0005 and ADR 0010 require.

A connector reacts to a failed listing in one of two ways:

- **Retry:** it returns the error. The page fails, the cursor stays unchanged
  (ADR 0005), a job attempt is spent, and the failure count goes up.
- **Control page:** it handles the failure itself and returns a successful page
  with no events and a new cursor. The new cursor holds the next step: a
  pending metadata check, the halved ranges, or the next range or repository
  after a gap. No attempt is spent, and the failure is logged, not stored as an
  error.

Narrowing progress is therefore only ever written by a successful page.

### Retry, then check, then narrow, then gap

1. While `cursor_failures` is below 2, the connector returns the error and the
   runner retries with its existing backoff. On the job's last attempt it does
   not retry and goes on to rule 2, because a returned error would fail the job
   and leave the remaining repositories unscanned.
2. On the next failure the connector schedules a check of the repository's
   metadata endpoint, which it already uses for verification, as the next page.
   - If it returns `404`, `409` or `451`, or describes a repository that is no
     longer the public, non-fork repository that was verified, the repository
     gets the existing unavailable gap from ADR 0010 and the scan moves on.
   - If it fails in any other way, the host is treated as unhealthy. The error
     is returned, the check stays pending, and no gap is written.
   - If it succeeds, the failure is specific to the commit listing and the
     repository is marked degraded in the cursor.
3. For a degraded repository the connector halves the date range and scans the
   halves in order. A further failure on a range longer than 30 days is not
   retried: the metadata check of rule 2 runs again, and if the repository
   still answers the range is halved again. Both steps are control pages, so
   no job attempt is spent.
4. A range of 30 days or less that fails is retried like rule 1. If it still
   fails, the metadata check of rule 2 runs again. Only when the repository
   still answers is the range recorded as a boundary coverage gap, and the
   scan continues.
5. Requests for a repository, including failed listings, their retries, fetches
   that failed for other reasons and metadata checks, count against the
   existing page budget
   (`UATU_COMMIT_MAX_PAGES`). Reaching it ends the repository with the existing
   page-limit gap, after the metadata check that follows every failed listing.
   For a degraded repository that gap covers only the ranges not read
   completely. The budget is
   checked when a control page counts the requests, so a repository can exceed
   it by at most three requests: the two retries of a failing listing and the
   final metadata check.
6. A failure that carries `Retry-After` or an exhausted rate limit is always
   returned to the runner, without a metadata check or narrowing, so the
   requested pause is honoured.

A window without a start uses the per-forge floor from ADR 0010 for the ranges
and the gaps.

### Cursor compatibility

The cursor stores the pending ranges and a pending check, so a restart resumes
where it stopped. It does not store repository paths.

While either is set, the cursor encodes its page as `0` and carries the real
page in a separate field. Collectors from earlier releases reject a page below
1, so they fail the fetch and retry the job later instead of reading the wrong
pages and dropping the pending ranges.

### Diagnostics

- The gap reason is generic and does not name the repository.
- When a connector skips, narrows or gives up on a repository, the worker logs
  the source, repository, HTTP status and date range at warning level. This also
  applies to the existing 404, 409, 451, page-limit and release-limit skips.
- Response bodies are never logged. Repository names are not written to the
  database by this path.

## Consequences

- The no-gap guarantee during an outage covers only outages the metadata
  endpoint shows. If commit listings fail for every repository while metadata
  still answers, repositories are narrowed and gaps are written.
- Each retry spends a job attempt, and attempts are not restored. One
  repository that fails for every range can use all attempts but the last. On
  the last attempt listings are not retried, so repository-specific failures
  cannot fail the job, but short ranges then become gaps after the metadata
  check alone, and any unrelated error fails the job.
- A boundary gap is not retried by later incremental scans. Commits in a range
  the host could not serve stay missing until a new backfill.
- Until [#54](https://github.com/project-uatu/backend/issues/54) is fixed, a
  commit scan that ends with any boundary gap is followed by full backfills,
  which repeat the retry and narrowing cost for a repository that keeps
  failing.
- A degraded repository needs more requests, bounded by the page budget plus
  at most three requests. A
  repository that was being checked when an outage ended is narrowed once even
  if its listing has recovered.
- Operator logs contain names of public repositories next to a job. Log access
  and retention need the same care as other operational data.
- Schema: three columns on `jobs`. During a rolling update, a collector from an
  earlier release that claims a job with a narrowed cursor spends an attempt
  on it and leaves it for a current collector. Old collectors should be
  replaced promptly.

## Validation

- A repository that always returns `5xx` does not stop later repositories.
- A `5xx` that clears within two retries leaves no gap, for a whole window and
  for a short range of a degraded repository.
- A long range that fails while shorter ranges succeed yields the commits from
  the shorter ranges, and a gap only for ranges that still fail.
- A `5xx` on the metadata endpoint writes no gap and narrows no range, whether
  it starts before or during narrowing.
- The page-limit gap of a degraded repository covers only its unread ranges.
- A repository removed or made private while its listing fails is skipped as
  unavailable, and none of its commits are stored afterwards.
- A repository that fails for every range of a 100-day window does not exhaust
  the default ten attempts.
- Every page makes exactly one upstream request.
- A failure with `Retry-After` is returned without a check or narrowing.
- Only consecutive listing failures with a status from Scope are counted; the
  count lapses when the cursor changes and resets on any other failure.
- A cursor with pending ranges or a pending check is rejected by the previous
  release's cursor validation, and resumes after a restart.
- A window without a start is narrowed from the per-forge floor.
- No gap reason names a repository; the warning log does.
- The same tests pass for GitHub, GitLab and Forgejo.
