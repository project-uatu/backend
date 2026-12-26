# 0018: Privacy lifecycle, retention and deletion

Status: Proposed

Date: 2026-12-26

Issue: [#10](https://github.com/project-uatu/backend/issues/10)

Decision authority: Proposed for maintainer acceptance. Implementation requires
this ADR to become Accepted.

Prerequisites: [ADR 0004](0004-person-identity-event-model.md),
[ADR 0007](0007-versioned-person-api.md),
[ADR 0017](0017-identity-administration.md).

## Context

ADR 0007 keeps the person API private and leaves lifecycle work to #10. The
current schema preserves raw source evidence independently of people, while
identity administration can change derived associations. A takedown therefore
needs more than deleting a person row: collection must stop, current derived
associations must be hidden, raw identities and payloads need a retention
policy, and backups must not resurrect deleted data.

Public profile redistribution is a separate decision. It must not be enabled by
a deletion or export feature, and raw identities, email addresses and source
payloads must never appear in default public responses.

## Alternatives

| Approach | Benefits | Costs |
|---|---|---|
| Immediately hard-delete every row and backup | Simple deletion semantics | Destroys audit evidence, breaks restore consistency and can recreate data |
| Soft-delete only | Fast takedown with little schema work | Leaves personal data available and does not define retention or backups |
| Audited takedown, bounded retention and deletion with restore safeguards | Supports privacy, audit and operational recovery | Requires lifecycle state, retention jobs, runbooks and backup procedures |
| Manual database cleanup by operators | Maximum flexibility | Error-prone, unauditable and unable to cover exports or backups safely |

## Decision

### Scope and privacy boundary

This ADR covers authenticated takedown, export, redaction, retention and deletion
operations for tracked people and their derived data. It does not authorize
public profiles, public sharing or redistribution of source data. Those require
a separate accepted privacy and terms-of-service decision.

All lifecycle operations use the existing authenticated operator credential,
require an `Idempotency-Key`, and produce an append-only audit record with the
operation ID, type, actor, request ID, reason, evidence, timestamps and safe
result. Replaying the same operation returns its original result; reusing a key
with different parameters returns `409`. Default API responses and errors never
contain raw identity values, email addresses or source payloads.

### Takedown

- Takedown immediately marks the person unavailable to non-operational queries,
  stops new collection and cancels active collection work. It does not delete
  raw evidence or prior identity claims.
- The person receives a durable privacy state containing the takedown time,
  retention policy, deletion state and any legal hold. Collection jobs and
  checkpoints are retained only for audit and are not used to resume collection.
- A legal hold pauses deletion, not the takedown or the collection stop. Holds,
  releases and retention changes require a new audited operation.

### Export and redaction

- Export creates a new, bounded, access-controlled artifact with a documented
  purpose and recipient. It does not modify source data. The operation records
  the recipient, purpose, creation time and artifact hash.
- Exports exclude raw identity keys, email addresses and source payloads by
  default. Any exception requires explicit, narrowly scoped operator approval
  and is recorded in the audit record.
- Redaction applies to derived copies and exports. Raw evidence is never silently
  rewritten. If raw redaction is required, a new redacted payload version is
  created while the original remains access-restricted until its retention
  deadline; the redaction and its reason are audited.

### Retention and deletion

The following are proposed defaults. They become effective only when accepted
and configured by the operator; a legal hold suspends deletion, not takedown.

| Data class | Proposed retention after takedown |
|---|---|
| Raw identities and source payloads | 90 days |
| Derived normalized events, associations, counts and collection state | 30 days |
| Audit and privacy-operation records | 365 days, with raw identity values redacted after 90 days |
| Backups | Expire after 35 days, with restore-time suppression of takedown and deletion tombstones |

Deletion is staged and auditable:

1. Stop collection and hide current derived associations immediately at takedown.
2. After the derived-data retention period, delete derived normalized data,
   associations, counts and collection state so re-normalization cannot recreate
   them.
3. After the raw-data retention period, delete raw actor keys, payloads and
   identity assignments while retaining only redacted audit tombstones required
   for accountability.
4. Expire old backups and apply takedown/deletion tombstones during every restore
   before the restored data can be served. A restore must never resurrect deleted
   personal data.

Deletion requires an authenticated operation and is recorded even when no rows
are changed. Retention policies and legal holds are versioned so later changes
cannot silently extend or shorten an existing person's deadline.

### Backups and recovery

Backups are not edited in place. Operators must expire old backups according to
the retention policy and run the documented restore procedure, which reapplies
privacy tombstones before opening the restored service. Backup restoration tests
must cover a person deleted before the backup, a person taken down after the
backup, and a legal hold that prevents deletion.

### Public-data and terms restrictions

Collection and redistribution are limited to data that Uatu is authorized to
process under the source API's terms. Private data, credentials and non-public
payloads are never collected or exported. Raw identities, email addresses and
source payloads are not redistributed. Any future public profile feature requires
separate review of source terms, licensing, attribution, minimization and the
operator's redistribution policy; this ADR does not grant that permission.

### API and compatibility

- Add explicit authenticated lifecycle endpoints; do not hide takedown or
  deletion inside identifier PATCH requests. Publish request, response, error,
  export and idempotency contracts in OpenAPI before implementation.
- Use bounded requests and deterministic operation results. Export downloads
  require a separate authenticated, audited operation.
- Schema changes are additive, ordered migrations with rolling-version
  compatibility. Existing people receive no implicit takedown or deletion.

## Consequences

- Personal data remains stored until its approved retention deadline. Storage,
  retention jobs and operator runbooks are required.
- Backup restoration needs tombstone-aware procedures and testing; deleting rows
  alone is not sufficient.
- Audit records are retained for accountability but must be redacted according
  to the same privacy policy.
- Public profiles, public exports and redistribution remain blocked until a
  separate privacy and terms decision is accepted.

## Validation

- Test authentication, idempotent replay, mismatched keys, bounded requests and
  safe errors for every lifecycle operation.
- Verify takedown stops collection and hides current associations without
  deleting raw evidence or prior claims.
- Verify exports are bounded, purpose/recipient audited and exclude raw identity
  values by default; verify redaction does not silently rewrite raw evidence.
- Test retention staging, legal holds, dependency-ordered deletion and the fact
  that deleted data cannot be recreated by normalization.
- Test backup expiration and restore-time suppression for pre-backup deletion,
  post-backup takedown and legal holds.
- Verify raw identities and payloads never appear in default responses and that
  public redistribution remains disabled without a separate accepted decision.
- Update the ADR index, `docs/plan.md`, README, OpenAPI and operator runbooks with
  the implementation. Run `gofmt -l .`, `go vet ./...`, `go test ./...` and
  `go test -race ./...` before the implementation PR.
