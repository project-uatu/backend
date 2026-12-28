# Uatu backend delivery plan

Open issues as of 2026-12-28 · [Roadmap refresh #88](https://github.com/project-uatu/backend/issues/88)

**Start with collection correctness and privacy recovery.** Fix the Forgejo
window first, reproduce the email attribution report, and define how a restore
will recover privacy decisions made after a backup. These can proceed in
parallel. The dashboard team can review the organization API contract meanwhile.

This is a proposed order. The [ADR index](adr/README.md) records approved
decisions. For major changes, link the relevant ADR from the issue and obtain
maintainer acceptance on a separate documentation branch before coding.

## What has landed

- Issues #1–#9 are closed. Uatu runs `serve` and one-shot or continuous `collect`
  against PostgreSQL. It collects GitHub, GitLab.com and Codeberg activity and
  bounded commit history. Kubernetes is the primary deployment; the separate
  kind workflow exercises the [runtime contract](adr/0008-kubernetes-delivery-contract.md).
- Organization project previews and collection progress are available. The
  project preview includes at most ten top contributors. Missing entries
  cannot establish zero activity.
- Under [ADR 0017](adr/0017-identity-administration.md), PRs #64 and #66–#71
  added audited identity operations, claims and conflicts, normalization
  generations, rename, split and merge. Cross-forge links require explicit
  assignment. Matching display names are insufficient.
- [Takedown #73](https://github.com/project-uatu/backend/pull/73) stops
  collection and hides current derived associations. Retention, permanent
  deletion and safe restoration still need implementation.

## 1. Correct collection and attribution

Use separate PRs so each regression can be reproduced and reviewed independently.

| Order | Work | Evidence to close |
|---|---|---|
| First | [#79 Forgejo windows](https://github.com/project-uatu/backend/issues/79) | Test both bounds for feed and heatmap requests, resumed cursors and incremental scans. Verify coverage never extends beyond the scan. |
| Next | [#80 Page sizes](https://github.com/project-uatu/backend/issues/80) | Exercise small and maximum sizes across connectors, including resume without skipped or repeated records. Document and test any fixed upstream limit. |
| After measuring | [#78 Retry budget](https://github.com/project-uatu/backend/issues/78) | Compare request counts and progress across multiple failing repositories and a sustained outage. Restore attempts after successful pages only if accepted and bounded. Preserve retry, narrowing and gap behavior under [ADR 0015](adr/0015-persistent-repository-failures.md). |

Three independent changes can start alongside #79:

- [#83 Assigned email](https://github.com/project-uatu/backend/issues/83):
  reproduce duplicate assignment and duplicate event attribution separately.
  Document normalization and conflicts, preserve global uniqueness and test
  replay. Resolve any counting defect before signing off relationship totals.
- [#81 GitHub logins](https://github.com/project-uatu/backend/issues/81):
  test leading, trailing and consecutive hyphens plus valid single hyphens at
  the validator and its callers.
- [#82 Database deadlines](https://github.com/project-uatu/backend/issues/82):
  inventory unbounded calls. Separate latency-sensitive API reads from long
  collector transactions. Test cancellation, error responses and rollback
  without interrupting valid collection.

## 2. Complete the privacy lifecycle alongside collection fixes

[ADR 0018](adr/0018-privacy-lifecycle.md) covers the following work. Publish
each operation's [OpenAPI contract](openapi/v1.yaml) first. Test operator
authentication, idempotent replay, conflicting keys, safe errors and audit records.

1. [#75 Retention and deletion](https://github.com/project-uatu/backend/issues/75):
   first define versioned deadlines, legal holds and durable tombstones with
   #76. Then delete derived data and collection state before raw identities and
   payloads. Test that normalization cannot rebuild deleted associations.
2. [#76 Backups and restores](https://github.com/project-uatu/backend/issues/76):
   review [proposed ADR 0019](adr/0019-privacy-recovery.md) for recovery after
   a post-backup takedown, shared evidence and conflicting legal holds.
   Once the tombstone format is stable, implement backup expiry and a restore
   runbook that reapplies current privacy decisions before serving traffic.
   Rehearse pre-backup deletion, post-backup takedown and legal holds. Make a
   successful restore drill a release condition for destructive deletion.
3. [#74 Export and redaction](https://github.com/project-uatu/backend/issues/74)
   can proceed in parallel. Deliver bounded JSON/CSV exports with audited
   purpose, recipient, hash and separately authorized downloads. Then test
   redaction of derived copies, preserving raw evidence. Exclude raw identity
   keys, emails and payloads by default. Apply retention rules to artifacts.

## 3. Deliver organization reads and measure their cost

1. [#63 Organization aggregates](https://github.com/project-uatu/backend/issues/63):
   agree on shared-event counting, empty results, coverage and pagination in
   an accepted extension to [ADR 0014](adr/0014-combined-read-endpoints.md).
   Deliver the timeline first: required RFC3339 bounds, at most 366 days,
   day/week/month buckets, recorded-event totals and complete, partial,
   unknown or unavailable coverage. Then deliver deterministic person/project
   pages with row and column filters. Distinguish shared events from activity
   on the same project.
2. Test both reads with explicitly linked and unlinked people, takedowns,
   gaps and large projects. Use stored public activity only. Avoid per-person
   requests, upstream calls and collection writes. Check that private data,
   raw evidence and internal collection details stay out of responses.
3. [#87 Summary costs](https://github.com/project-uatu/backend/issues/87):
   baseline existing person queries now and reuse #63's fixtures with hundreds
   of people and many projects. Agree on latency targets, record query plans
   and measure totals and pagination. If indexed reads meet targets, publish
   results and stop. Otherwise seek ADR approval for PostgreSQL materialization,
   including refresh, invalidation and privacy tests. Keep external queues out.

## 4. Decide on extensions individually

Keep product extensions deferred until Kubernetes operation is stable and
the applicable identity and privacy requirements are met.

- [#84 Standalone containers](https://github.com/project-uatu/backend/issues/84)
  can proceed independently of dashboard work after Kubernetes validation.
  Document and exercise one-shot deployment first, then approved loop mode.
  Cover PostgreSQL, secrets, graceful shutdown and replica safety. Confirm
  ADR coverage before changing runtime behavior.
- [#77 Sharing and tenant isolation](https://github.com/project-uatu/backend/issues/77):
  begin policy review early. Require a separate accepted ADR covering source
  terms, minimization, attribution, tenant boundaries, operator approval and
  audit. Keep public redistribution disabled pending approval.
- [#85 OIDC/OAuth onboarding](https://github.com/project-uatu/backend/issues/85):
  settle account ownership, provider configuration, sessions, authorization
  and account removal in an accepted ADR. Test conflicts and revocation.
  Resolve tenant boundaries with #77 before any multi-tenant rollout.
- [#86 StackExchange](https://github.com/project-uatu/backend/issues/86):
  evaluate source terms, quotas and attainable coverage. Require an accepted
  source ADR before implementation. Reuse the bounded paging tests from #80
  with sanitized fixtures for quota exhaustion, gaps and restart.

## Closing the tracking issues

- [#10 Identity and privacy](https://github.com/project-uatu/backend/issues/10):
  verify the merged identity and takedown work against the original criteria,
  then review #74–#76 and the restrictions documented through #77. Public
  profile launch is outside this issue.
- [#12 Standalone and extensions](https://github.com/project-uatu/backend/issues/12):
  use #84 for deployment and #74, #77, #85, #86 and #87 for the separate
  decisions. Review closure after the standalone instructions are exercised
  and the follow-ups are linked. Keep dashboard delivery in #63.
- Close #88 when this roadmap is reviewed and merged.

For each implementation, update the README, API specification and runbooks
as applicable. Run `gofmt -l .`, `go vet ./...`, `golangci-lint run`,
`go test ./...` and `go test -race ./...`. Use offline fixtures and an
isolated PostgreSQL database via `UATU_TEST_DATABASE_URL`.
