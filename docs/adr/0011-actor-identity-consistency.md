# 0011: Actor identity consistency and legacy quarantine

Status: Accepted

Date: 2026-12-23

Decision authority: Accepted by the maintainer on 2026-12-23.

Issue: [#4](https://github.com/project-uatu/backend/issues/4) and [#6](https://github.com/project-uatu/backend/issues/6)

Prerequisites: [ADR 0004](0004-person-identity-event-model.md),
[ADR 0005](0005-resumable-collection.md).

## Context

Raw-event validation currently checks actor key shape but does not ensure that
identity normalization will succeed. Persistence can therefore commit a raw event
and actor JSON without the corresponding actor-index row. Cross-forge actor keys
can also be resolved against another forge's assignments. Existing rows may
already contain these inconsistencies, so new validation alone is insufficient.

## Alternatives

| Approach | Advantages | Costs |
|---|---|---|
| Reject malformed new writes, require same-forge actors, and quarantine legacy rows | Keeps derived state consistent and avoids inferring identities | May reject previously accepted input and requires legacy remediation |
| Persist raw events but quarantine malformed actors | Preserves source evidence | Requires explicit gap and recovery semantics |
| Allow cross-forge actors deliberately | Supports more identity topologies | Broadens resolution behavior and requires careful policy and tests |
| Leave current behavior | Avoids migration work | Leaves missing indexes and possible cross-forge links |

## Decision

Proposed for maintainer acceptance:

- Validate actor values with provider-aware normalization before committing new
  pages. Reject and roll back the page when an actor cannot be normalized.
- Require a non-email actor's forge instance to match the raw event's forge.
  Email keys remain global.
- Preserve legacy raw payloads, mark affected normalization or coverage as
  failed or gapped, and require explicit remediation. Do not automatically infer
  identities or delete raw actor evidence.
- Clarify ADR 0004 and ADR 0005 with this decision. Any schema constraint or
  automatic legacy repair requires a separate accepted change.

## Consequences

Previously accepted malformed input may be rejected, and direct store callers
must provide same-forge actor keys. Built-in connectors already filter identity
keys, but validation must remain correct at store and event boundaries. Legacy
rows need an operational remediation path. Package boundaries and raw-evidence
preservation must remain intact.

## Validation

Add table-driven tests for malformed and canonical actor values, page rollback
against isolated PostgreSQL, same-forge enforcement, legacy quarantine, and
identity-update requeue behavior. Run the full unit and race suites and the
PostgreSQL integration suite when a test database is available.
