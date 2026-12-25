# 0013: API commit, rejection, and shutdown invariants

Status: Accepted

Date: 2026-12-23

Decision authority: Accepted by the maintainer on 2026-12-23.

Issue: [#6](https://github.com/project-uatu/backend/issues/6) and [#7](https://github.com/project-uatu/backend/issues/7)

Prerequisites: [ADR 0007](0007-versioned-person-api.md),
[ADR 0008](0008-kubernetes-delivery-contract.md).

## Context

Person creation can commit before a follow-up job read fails, producing a `500`
for an already-created resource. Forge resolution can write metadata before
request validation finishes. HTTP shutdown can return on a timeout while active
handlers remain running, risking unsafe database cleanup.

## Alternatives

| Approach | Advantages | Costs |
|---|---|---|
| Commit means success, no rejected-request writes, and bounded close-and-await shutdown | Consistent client semantics and defined goroutine lifetimes | Changes response ordering and may interrupt requests after the shutdown deadline |
| Make 500 mean no commit | Strong no-side-effects-on-error guarantee | Requires transactional response reads and more restructuring |
| Allow rejected-request forge writes | Simpler request ordering | Unexpected persistent side effects for failed requests |
| Return immediately on shutdown error | Simple control flow | Handlers may outlive the server and database cleanup |

## Decision

Proposed for maintainer acceptance:

- Once `CreateOnboardedPerson` commits successfully, return `201` using the
  returned person and job data. A later response read must not turn the committed
  creation into a `500`; if response data cannot be constructed from the return
  values, move the required read into the transaction.
- Rejected requests must not create or update forge metadata or other persistent
  state. Validate before upserting or defer the write until validation succeeds.
- Allow a bounded graceful HTTP shutdown. If shutdown fails or times out, close
  remaining connections and await the server goroutine before database cleanup.
  Document that in-flight requests may be interrupted after the deadline.

## Consequences

API response ordering and rejected-request side effects change. Shutdown remains
bounded but can interrupt in-flight requests after the grace period. Implementations
must preserve safe error responses and ensure database cleanup occurs only after
handlers have exited.

## Validation

Test a committed create with a failing follow-up read, rejected create/PATCH/sync
requests against isolated PostgreSQL, and a blocked handler during shutdown. Run
the server unit tests, full unit and race suites, and PostgreSQL integration tests
when a test database is available.
