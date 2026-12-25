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
| Retry first, then narrow the date range, then record a gap | Reads what the host can serve; bounded | New cursor state and one new job column |

## Decision

This extends the gap rule in ADR 0010; the rest of ADR 0010 is unchanged.

### Scope

The rule applies to listing commits for one repository in the GitHub, GitLab
and Forgejo commit connectors, and to the statuses `500`, `502`, `503` and
`504`. Person-history connectors are out of scope.

### Counting failures at one cursor

- Add `jobs.cursor_failures`, the number of consecutive failed fetches at the
  current cursor. A retry after a failed fetch increments it. Persisting a page
  that changes the cursor resets it to zero.
- Pass the value to connectors in the page request.

### Retry, then narrow, then gap

1. While `cursor_failures` is below 2, the connector returns the error and the
   runner retries with its existing backoff.
2. On the next failure the connector checks the repository's metadata endpoint,
   which it already uses for verification.
   - If it returns `404`, `409` or `451`, the repository is gone. It gets the
     existing unavailable gap from ADR 0010 and the scan moves on.
   - If it fails in any other way, the host is treated as unhealthy. The error
     is returned, and no gap is written.
   - If it succeeds, the failure is specific to the commit listing and the
     repository is marked degraded in the cursor.
3. For a degraded repository the connector halves the date range and scans the
   halves in order. A further `5xx` on a range halves it again without spending
   another job attempt.
4. A range of 30 days or less that still fails is recorded as a boundary
   coverage gap for that range, and the scan continues.
5. Requests for a repository, including failed ones, earlier retries and
   metadata checks, count against the existing page budget
   (`UATU_COMMIT_MAX_PAGES`). Reaching it ends the repository with the existing
   page-limit gap. A metadata check on a page that ends in an error is not
   counted, because a failed page does not change the cursor.
6. A failure that carries `Retry-After` or an exhausted rate limit is always
   returned to the runner, without a metadata check or narrowing, so the
   requested pause is honoured.
7. Before a failure records a gap under rule 4 or 5, the connector checks the
   metadata endpoint again. If that fails, the error is returned for a retry
   and no gap is written, so an outage that starts during narrowing leaves no
   false gap.

The cursor stores the pending ranges, so a restart resumes where it stopped. It
does not store repository paths.

### Diagnostics

- The gap reason is generic and does not name the repository.
- When a connector skips, narrows or gives up on a repository, the worker logs
  the source, repository, HTTP status and date range at warning level. This also
  applies to the existing 404, 409, 451, page-limit and release-limit skips.
- Response bodies are never logged. Repository names are not written to the
  database by this path.

## Consequences

- One repository that keeps failing costs at most two retried job attempts.
  A job can still run out of attempts if about four repositories behave this
  way in one scan.
- A boundary gap is not retried by later incremental scans. Commits in a range
  the host could not serve stay missing until a new backfill.
- A degraded repository needs more requests, bounded by the page budget.
- Every metadata check is counted in the stored fetch report.
- The metadata check adds one request when a repository becomes degraded and
  one before each gap. These share a page with the failed listing, so they are
  not reserved against the quota bucket; this is an exception to the
  one-request-per-page rule in ADR 0010.
- Operator logs contain names of public repositories next to a job. Log access
  and retention need the same care as other operational data.
- Schema: one integer column on `jobs`. Workers on the previous release ignore
  it and the new cursor fields, so they keep the old behaviour for jobs they
  claim during a rolling update.

## Validation

- A repository that always returns `5xx` does not stop later repositories.
- A `5xx` that clears within two retries leaves no gap.
- A long range that fails while shorter ranges succeed yields the commits from
  the shorter ranges, and a gap only for ranges that still fail.
- A host-wide `5xx`, including the metadata endpoint, writes no gap, whether
  it starts before or during narrowing.
- Narrowing stays within the page budget and the host quota, and resumes after
  a restart.
- `cursor_failures` increments on retry and resets when the cursor advances.
- No gap reason names a repository; the warning log does.
- The same tests pass for GitHub, GitLab and Forgejo.
