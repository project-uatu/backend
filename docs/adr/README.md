# Architecture decision records

Create an ADR before implementing a major change: persistent schema or identity
rules, collection contracts, API behavior or authentication, deployment topology,
new source strategies, or persistent cache/retention policy.

1. Copy [the template](template.md) to the next `NNNN-short-title.md`.
2. Describe the context, alternatives, decision, consequences and validation.
   Link the implementation issue and any prerequisites.
3. Start with `Proposed`. Obtain maintainer acceptance before implementation,
   then change the status to `Accepted`.
4. Implement in a separate change after acceptance. An issue or proposed ADR
   alone is not permission to start the major change.
5. Preserve accepted decision history. Supersede an ADR with a new one instead
   of silently changing its decision.

Routine fixes, including correcting this repository's module path, do not need
an ADR unless they change an architectural contract.

## Records

| Record | Status |
|---|---|
| [0001: PostgreSQL and backend-only scope](0001-postgresql-backend-scope.md) | Accepted |
| [0002: Kubernetes collector scheduling](0002-kubernetes-collector.md) | Accepted |
| [0003: Read-only scaffold API](0003-read-only-scaffold-api.md) | Accepted |
| [0004: Person, identity and event data model](0004-person-identity-event-model.md) | Accepted |
| [0005: Resumable bounded collection and normalization](0005-resumable-collection.md) | Accepted |
| [0006: GitHub event enumeration and coverage strategy](0006-github-event-enumeration.md) | Accepted |
| [0007: Versioned person API, authentication and privacy](0007-versioned-person-api.md) | Accepted |
| [0008: Kubernetes delivery contract and separate Helm chart repository](0008-kubernetes-delivery-contract.md) | Accepted |
| [0009: GitLab.com and Codeberg connectors](0009-gitlab-codeberg-connectors.md) | Accepted |
| [0010: Bounded seeded-repository commit history](0010-commit-history.md) | Accepted |
| [0011: Actor identity consistency and legacy quarantine](0011-actor-identity-consistency.md) | Accepted |
| [0012: Collector attempt and failure semantics](0012-collector-failure-semantics.md) | Accepted |
| [0013: API commit, rejection, and shutdown invariants](0013-api-and-shutdown-invariants.md) | Accepted |
| [0014: Combined read endpoints for people and projects](0014-combined-read-endpoints.md) | Accepted |
| [0015: Persistent upstream failures for one repository](0015-persistent-repository-failures.md) | Accepted |
| [0016: Collection progress in the API](0016-collection-progress.md) | Accepted |
| [0017: Audited identity administration and re-normalization](0017-identity-administration.md) | Accepted |
| [0018: Privacy lifecycle, retention and deletion](0018-privacy-lifecycle.md) | Accepted |
| [0019: Recover privacy decisions across database restores](0019-privacy-recovery.md) | Accepted |
| [0020: Require trusted enrollment for recovery fence upgrades](0020-recovery-upgrade-fence.md) | Accepted |
| [0021: Organization activity and person/project relationships](0021-organization-reads.md) | Proposed |
