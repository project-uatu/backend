# 0012: Collector attempt and failure semantics

Status: Accepted

Date: 2026-12-23

Decision authority: Accepted by the maintainer on 2026-12-23.

Issue: [#4](https://github.com/project-uatu/backend/issues/4)

Prerequisites: [ADR 0002](0002-kubernetes-collector.md),
[ADR 0005](0005-resumable-collection.md).

## Context

Queued-job release and reclaim paths can exceed the configured attempt limit.
Independent fetch, persistence, heartbeat, and cancellation errors can mask one
another. Deterministic normalization failures currently consume all retries
instead of becoming visible permanent failures immediately.

## Alternatives

| Approach | Advantages | Costs |
|---|---|---|
| Enforce attempt bounds and classify permanent versus transient errors | Bounded work and timely visible permanent failures | Requires explicit error taxonomy and careful cancellation handling |
| Retry every error to the cap | Simple and bounded | Wastes attempts and delays permanent-failure visibility |
| Fail every normalization error immediately | Simple failure path | Incorrectly fails transient database and infrastructure errors |

## Decision

Proposed for maintainer acceptance:

- Enforce `attempts < max_attempts` for queued as well as running claims, and
  never requeue exhausted work during release.
- Preserve independent failures with `errors.Join` or an explicitly documented
  equivalent. Apply sanitization at logging boundaries without discarding the
  returned error chain needed for recovery.
- Route deterministic normalization failures, such as missing handlers or invalid
  payload schemas, through `FailNormalizationJob`. Retry transient database,
  lease, and upstream failures with bounded backoff. Keep lease-loss recovery
  distinct from permanent failure.
- Define the permanent/transient taxonomy with sentinel or custom errors and
  cover cancellation and simultaneous-failure cases.

## Consequences

Retry counts, job statuses, and log contents may change. Permanent failures become
visible sooner, while transient failures retain bounded recovery. Error handling
must not expose credentials or private upstream details.

## Validation

Test claim-release-claim with `MaxAttempts=1`, simultaneous sentinel failures,
cancellation cleanup, permanent versus transient normalization, and bounded retry
exhaustion. Use collector stubs for unit tests and isolated PostgreSQL for store
integration tests, then run the full unit and race suites.
