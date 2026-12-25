# 0017: Audited identity administration and re-normalization

Status: Accepted

Date: 2026-12-25

Issue: [#10](https://github.com/project-uatu/backend/issues/10)

Decision authority: Accepted by the maintainer on 2026-12-25. Implementation
follows in separate changes after this acceptance.

Prerequisites: [ADR 0004](0004-person-identity-event-model.md),
[ADR 0007](0007-versioned-person-api.md),
[ADR 0011](0011-actor-identity-consistency.md), and completed issues #3 and #6.

## Context

The current API can add or remove identifiers, but it cannot perform audited
merges or splits, explicitly resolve a rename, or reassign an account that
is already assigned to another person. Onboarding the same display name on two
forges therefore creates unrelated person rows. Automatic merging would be
unsafe: names, email evidence and a 404 response do not prove that accounts
belong to one person.

ADR 0004 keeps raw events independent of persons and derives `event_people`
from current identity assignments. ADR 0007 keeps the versioned API private and
defers lifecycle work to #10. ADR 0011 requires raw actor evidence to survive
legacy remediation. Identity administration must preserve those guarantees while
making every manual decision and its effect on derived data auditable.

## Alternatives

| Approach | Benefits | Costs |
|---|---|---|
| Merge automatically from display names or email evidence | Little operator work | False merges, lost provenance and no safe conflict resolution |
| Mutate raw events or delete the source person during a merge | Simple row movement | Destroys shared evidence and breaks audit/history |
| Add explicit, transactional operations with append-only claims and versioned re-normalization | Preserves evidence and makes identity changes reviewable | Requires audit state, locking and careful re-normalization |
| Only add more identifier PATCH operations | Small incremental change | Cannot represent whole-person merges, splits or account reassignment safely |

## Decision

### Scope and privacy boundary

This ADR covers authenticated merge, split, rename and identity-claim/conflict
operations, including their derived-data and re-normalization semantics. It does
not authorize public profile redistribution or promise erasure. Takedown,
export/redaction, retention, deletion, backups and public-data/ToS restrictions
require a separate privacy ADR before those capabilities are implemented.

### Authenticated, audited operations

- Use the existing authenticated `/v1` operator credential for every operation;
  do not introduce browser sessions or per-user authorization in this ADR.
- Require an `Idempotency-Key` for merge, split, rename and manual claim
  operations. Replaying the same operation returns its original result; reusing
  the key with different parameters returns `409`.
- Record an operation ID, type, actor, request ID, source/target person IDs,
  evidence and timestamps. Link the resulting identity claims and normalization
  jobs to that operation. Never delete prior claims or raw evidence.
- Return safe errors without SQL, credentials, raw payloads or identity values.
  Unknown people return `404`, malformed requests `400`, authentication failures
  `401`, and identity conflicts `409`.

### Identity and rename rules

- Immutable forge account IDs are the stable account key. A login rename adds or
  updates an audited login claim while retaining the account ID and prior claim
  history. Never infer a rename from a 404, a missing login or a display name.
- Account IDs and logins remain instance-scoped; email keys remain global and
  use the normalization rules in ADR 0004.
- A rename or claim that would assign a key to a different person requires an
  explicit conflict resolution or merge operation. It must not silently
  overwrite the existing assignment.
- Accepted manual claims require a reviewer. Conflicting claims are recorded as
  conflicts and leave the current assignment unchanged until an authenticated
  resolution is committed.

### Merge and split

- Merge and split are explicit operator decisions, not automatic identity
  inference. Each operation locks the affected people, keys and assignments and
  commits all changes atomically or rolls back completely.
- A merge retains the raw events and claim history and soft-retires the source
  person with a reference to the surviving person; it does not hard-delete the
  source row. Identity assignments move to the survivor with duplicate-key and
  conflict checks. Person-scoped jobs, checkpoints and coverage are not blindly
  combined: active work is coalesced or canceled and a fresh collection plan is
  queued with an auditable reason.
- A split moves only the explicitly selected identity keys to a new or existing
  person. The source retains its other assignments. The same conflict and audit
  rules apply.
- Raw events remain source-owned and shared. Derived `event_people` associations
  are rebuilt from the resulting assignments rather than copied blindly.

### Re-normalization

- Every identity operation records a durable generation and queues affected raw
  events for re-normalization at a new normalizer version. Raw payloads and actor
  evidence are immutable.
- New normalized actions and their `event_people` links are committed atomically;
  previous normalized versions remain available for audit but are not current.
  Queries read only the current generation.
- Once an identity change is accepted, associations from an older generation
  must not be presented as current. If replacement fails, the affected data is
  explicitly incomplete or gapped and requires retry or remediation; it is not
  silently served as a stale current timeline.
- The operation, identity claims and normalization job IDs provide an auditable
  path from a timeline change back to the decision that caused it.

### API and compatibility

- Add explicit operation endpoints under `/v1`; do not hide merge or split
  behavior inside identifier PATCH requests. Publish the request, response,
  error and idempotency contracts in `docs/openapi/v1.yaml` before implementation.
- Use bounded request bodies and deterministic operation results. Keep raw
  identities and payloads out of default responses and error messages.
- Schema changes are additive, ordered migrations with rolling-version
  compatibility. Existing duplicate people are not automatically merged; an
  operator runbook must cover their explicit remediation.

## Consequences

- The database needs durable operation/generation audit state in addition to the
  existing identity claims and assignments. Migrations must preserve old rows
  and support old replicas during rollout.
- Identity changes can cause substantial re-normalization work. It must be
  bounded, retryable and observable without blocking upstream collection.
- Merges and splits require careful locking and conflict handling across
  stateless replicas. Raw evidence is retained, so this ADR is not a deletion or
  takedown mechanism.
- Public profiles, export, redaction, retention and deletion remain blocked until
  the separate privacy decision and its documentation are accepted.

## Validation

- Test authentication, idempotent replay, mismatched idempotency keys, bounded
  bodies and safe error responses for every operation.
- Test cross-forge merges, duplicate-key conflicts, splits, manual claim review,
  conflict resolution and rename by immutable account ID. Verify that a 404 never
  causes a rename or merge.
- Verify raw events and prior claims survive every operation, source people are
  soft-retired rather than deleted, and person-scoped work is reconciled without
  duplicate active jobs.
- Verify re-normalization creates a new auditable version, leaves exactly one
  current action per raw event/action, rebuilds `event_people` from current
  assignments and never serves stale associations after a failed replacement.
- Test concurrent operations, transaction rollback, migration serialization and
  rolling-version compatibility against isolated PostgreSQL. Unit tests remain
  offline and use no real forge token.
- Update the ADR index, `docs/plan.md`, README and OpenAPI documentation with the
  implementation. Run `gofmt -l .`, `go vet ./...`, `go test ./...` and
  `go test -race ./...` before the implementation PR.
