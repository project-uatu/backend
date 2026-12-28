# 0020: Require trusted enrollment for recovery fence upgrades

Status: Accepted

Date: 2026-12-28

Decision authority: Accepted by the maintainer on 2026-12-28.

Issue: [#76](https://github.com/project-uatu/backend/issues/76)

Prerequisites: [ADR 0019](0019-privacy-recovery.md)

## Context

Migration 027 binds runtime access to a PostgreSQL database instance. A full
logical restore regenerates that instance ID, so an already enrolled database
stays fenced. A pre-027 logical restore has no runtime binding at all. Running
`migrate` on that restore currently applies 027 and enrolls the restored
database automatically. The runbook says to keep older restores fenced until
reconciliation and operator approval, but the migration itself does not enforce
that distinction.

A database's installation UUID, revision and migration history cannot prove
that it is a trusted live installation. They are also present in a restored
backup. External network fencing remains necessary, but cannot rely on
operators remembering to migrate only trusted databases.

## Alternatives

| Approach | Trade-off |
|---|---|
| Continue automatic enrollment on first 027 | Simplest upgrade, but a restored pre-027 schema can become serviceable without offline recovery. |
| Require external fencing only | Avoids migration changes, but leaves the enrollment bypass dependent on operator discipline. |
| Require explicit trusted-upgrade authorization before first enrollment | Adds one operational step for live upgrades, while making an unapproved restore fail closed. |

## Decision

Accepted by the maintainer on 2026-12-28:

1. Before migration 027 first enrolls a database that already contains a
   privacy installation, require a separate, explicit operator authorization
   with a purpose and ticket. The authorization must be supplied by the
   operator, not inferred from database contents, and must be recorded as part
   of the migration audit.
2. A `live` authorization is only for a verified trusted live installation. A
   `recovery` authorization may apply the schema migration but must leave the
   runtime fenced until the ADR 0019 reconciliation and operator approval are
   complete. Without either authorization, applying 027 must fail and leave the
   database without an admitted runtime binding.
3. A fresh installation and an already enrolled database do not need a new
   authorization. Running `migrate` again must not renew or turn a failed or
   unapproved enrollment into approval.
4. Physical copies, replicas, PITR and older binaries still require external
   fencing; this change does not claim to detect them.

## Consequences

A trusted live installation upgrading from schema 022–026 needs a one-time
`live` authorization before the first 027 migration. A recovery copy needs a
separate `recovery` authorization and remains offline through reconciliation
and approval. Operators must not substitute one purpose for the other. Failed
authorization leaves the deployment offline and requires investigation rather
than a migration retry with weaker checks.

The change adds operational steps and migration tests, but does not enable
automatic deletion or change retention deadlines. Recovery approvals remain
separate from upgrade authorization: one must not substitute for the other.

## Validation

Exercise fresh installation, an authorized live upgrade from schema 026, an
unapproved restore of schema 026, and a recovery-authorized migration. The
unapproved case must fail migration and keep both `serve` and `collect`
fenced. The recovery case must remain fenced until reconciliation and operator
approval complete. Verify that retrying without authorization cannot enroll
the database, and that each authorized upgrade records its receipt. Repeat the
existing logical-restore, repeated-reconciliation and operator approval drills.
Keep production deletion disabled during these tests.
