# 0019: Recover privacy decisions across database restores

Status: Proposed

Date: 2026-12-28

Issues: [#75](https://github.com/project-uatu/backend/issues/75),
[#76](https://github.com/project-uatu/backend/issues/76),
[#74](https://github.com/project-uatu/backend/issues/74)

Prerequisites: [ADR 0017](0017-identity-administration.md) and
[ADR 0018](0018-privacy-lifecycle.md).

## Context

A dump taken on Monday cannot record a Tuesday takedown. Running the ordinary
startup schema check on Monday's dump would let readers and collectors see
the old person. A person ID alone is also insufficient if a split or merge
moved an identity between Monday and Tuesday. A shared commit may concern
both a person due for deletion and someone whose evidence is on hold.

## Alternatives

| Approach | Trade-off |
|---|---|
| Restore the dump and apply its own privacy rows | Loses every later decision. |
| Copy a periodic privacy snapshot alongside the dump | Leaves a gap between the last copy and the last acknowledged operation. |
| Recover a current PostgreSQL copy separately and reconcile offline | Requires an independent recovery source and a verified recovery point. Keeps the existing transaction boundary. |
| Introduce a separate online ledger service | Adds a second write authority and requires a protocol for partial commits. |

## Proposed decision

Maintainer acceptance is required before implementing this recovery protocol.
ADR 0018 still governs ordinary takedown, retention and private export.

1. Keep an append-only sequence of privacy changes in PostgreSQL. Allocate
   revisions under the identity lock. Each committed entry identifies the
   installation, person, operation, revision, effective policy, UTC deadlines,
   hold or release, suppression scope and completed deletion stages. Retain
   opaque references to affected evidence and identity history across moves.
   Never put addresses, payloads, export bytes or free-text reasons in the
   recovery manifest. Treat even opaque references as restricted data.
2. Operators must maintain an independent, lossless recovery source for
   acknowledged changes, such as a synchronous PostgreSQL standby with
   protected history. A periodic dump or asynchronous archive alone cannot
   establish freshness. Fence all writers before capturing the final revision.
   If the authoritative revision or complete history cannot be established,
   **keep the restored deployment offline**. Never infer freshness from time.
3. Restore into an isolated database with API and collector access disabled.
   Compare the installation ID and revision with the authoritative source.
   Reject missing history, foreign installations, incompatible schema or an
   ambiguous identity mapping. Replay in order under a database lock. Include
   people whose IDs changed and invalidate restored exports, pending downloads,
   collection leases and queued work for suppressed identities. A replay must
   preserve newer decisions and be safe to repeat after interruption.
4. Before reopening, verify the final revision, suppression of all affected
   reads and jobs, and completion of previously recorded erasures. Reapply
   current holds before evaluating any newly due work. Record the rehearsal or
   recovery result. Require explicit operator authorization to reopen.
5. Keep deletion stages per person and per affected record. Hide a subject
   immediately, including on shared events. Preserve unrelated contributors.
   Remove derived associations and collection state first. Where a raw row
   contains multiple subjects, retain a minimal version for the remaining
   contributors. Restrict the original until no applicable hold prevents its
   erasure. Block ambiguous cases for operator review; never report the raw
   stage complete while restricted originals remain. Suppress future ingestion
   of deleted evidence, including through another contributor's scan.
6. Track backup creation, expiration and confirmed destruction in the operator's
   backup inventory. Use the earliest applicable expiry across included
   subjects (35 days by default). Apply this to replicas of backups and
   recoverable archive chains. Preserve legally held evidence separately
   under access control. Expired backups are ineligible for restoration.
   Keep suppression history until all affected recovery points have expired
   and any outstanding holds or deletion obligations are resolved.

## Consequences

Deployment operators own database disaster recovery and backup destruction.
Uatu must expose verifiable reconciliation results. A failed restore check
extends downtime. A site without a current recovery source cannot safely
reopen an older backup. No additional online service is required.

## Validation

Before releasing destructive deletion, rehearse with disposable PostgreSQL
databases and sanitized fixtures. Verify both person and organization reads,
worker claims, normalization replay and export access after each case:

- Delete before backup; restore and replay twice. No association reappears.
- Back up, split or merge an identity, then take it down. Reconcile the older
  backup using current history and check both the old and new owner.
- Hold one contributor to a shared event; delete the other. Verify the hold
  protects the original, suppression persists and release resumes deletion.
- Interrupt replay, omit a revision, use a stale source and try an expired
  backup. Each failure must leave the deployment closed to traffic.
- Exercise expiration across a backup chain and verify destruction receipts
  before retiring any dependent recovery records.
