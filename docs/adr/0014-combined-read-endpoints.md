# 0014: Combined read endpoints for people and projects

Status: Accepted

Date: 2026-12-23

Issue: [#37](https://github.com/project-uatu/backend/issues/37) and
[#38](https://github.com/project-uatu/backend/issues/38)

Prerequisites: accepted ADRs [0001](0001-postgresql-backend-scope.md),
[0004](0004-person-identity-event-model.md) and
[0007](0007-versioned-person-api.md).

Decision authority: Accepted by the maintainer on 2026-12-24.

## Context

The `/v1` API reads one person at a time. The frontend needs two views across
people, and builds both from many small requests:

- The directory shows each person's source coverage and all-time project count.
  `GET /v1/persons` returns neither, so a page of 25 people needs at least 50
  extra requests.
- The projects page loads every person's projects and combines them in the
  browser. Requests grow with the roster. Adding per-person counts also counts
  an event more than once when several tracked people took part in it.

Constraints from ADR 0007: changes within `/v1` are additive, responses are
bounded, reads never call upstream services, and summaries are not materialized
without measurement.

Stored project names are paths such as `owner/repository`, without a forge. The
same path can exist on two forges, so a name alone does not identify a project
across the organization.

## Alternatives

| Option | Benefits | Costs |
|---|---|---|
| Optional fields on the person list and a new project list (chosen) | Additive, small responses by default, few requests | A second response shape for the person list; project totals are computed per request |
| Always return the extra fields in the person list | One response shape | Every client pays for the aggregation |
| Batch endpoint for several person IDs | Reusable for other data | Still needs a second request, and does not solve project search or sorting |
| Materialized project totals | Fast reads at any size | New schema, refresh and invalidation rules when identities or events change; no measurement shows the need |
| Combine the data in the frontend server | No backend change | Same number of backend requests, and still cannot count events once |

## Decision

Both parts are read-only, require the
operator key, and can be delivered in separate pull requests.

### Person list fields

- `GET /v1/persons` accepts an optional `include` parameter with a
  comma-separated list of `sources` and `project_count`. Unknown, empty or
  repeated values return `400`.
- `sources` has the same shape and meaning as in `GET /v1/persons/{id}`.
- `project_count` is the number of distinct project names over all recorded
  history. It equals the number of rows `GET /v1/persons/{id}/projects` returns
  without a time range, and so counts the same path on two forges once.
- Fields that were not requested are omitted. A requested field is always
  present: `sources` can be an empty array and `project_count` can be `0`.
  Neither means that the person has no activity.
- Each requested field adds at most one query for the whole page. Search,
  ordering, page limits and cursors do not change.

### Project list

`GET /v1/projects` lists projects across all tracked people, over all recorded
history.

| Parameter | Rule |
|---|---|
| `q` | Optional, up to 100 characters. Matches the project name, or a contributor using the same rules as person search |
| `sort` | `contributors` (default), `events` or `project` |
| `order` | `asc` or `desc`. Defaults to `asc` for `project` and `desc` otherwise |
| `limit` | 1 to 100, default 50 |
| `cursor` | Opaque keyset cursor bound to `q`, `sort` and `order` |

Each item contains:

- `forge` (the forge hostname) and `project`. Together they identify the project.
- `event_count`: distinct current events. An event counts once, whatever the
  number of people or roles involved.
- `contributor_count`: distinct tracked people.
- `contributors`: the top 10 people by events in that project, each with `id`,
  optional `display_name` and `event_count`. Ties are ordered by person ID.

A contributor's `event_count` includes shared events, so contributor counts can
add up to more than the project's `event_count`.

The `page` object also contains `total`, the number of projects that match `q`.
It is computed with the page and is part of the measurement below.

Search selects projects, not events: a project found through one contributor
still reports its full totals. Ties are ordered by project and then forge.

`GET /v1/projects/contributors` returns the complete contributor list for one
project. It requires `forge` and `project` as query parameters, because project
paths contain slashes, and uses `limit` (1 to 100, default 50) and `cursor`. Items
have the same fields and order as the preview. An unknown project returns `404`.

Both routes count only events linked through current identity assignments, as the
per-person routes do. Totals can change between pages while collection runs, so
an item can move, repeat or be missed when sorting by a count.

### Performance

- Compute results from stored events. Do not add an index or stored totals until
  a measurement shows the need.
- Organizations range from small teams to large enterprises, so measure with
  synthetic data at three sizes:

  | Size | People | Current events | Purpose |
  |---|---|---|---|
  | Small | 50 | 50,000 | Must meet the target |
  | Large | 500 | 1,000,000 | Must meet the target |
  | Stress | 5,000 | 10,000,000 | Shows where computing per request stops working |

- The target is a 95th percentile below one second for a page of 100.
- Limit each project query to five seconds and return `503` when it is exceeded,
  so that slow reads cannot hold database connections.
- If a required size misses the target, try an index first. Stored totals need
  another accepted ADR. Clients would not need to change, because the response
  stays the same.
- Document the largest size that meets the target.

## Consequences

- A directory page needs one backend request instead of at least 51, and the
  projects page no longer depends on roster size.
- Organization event counts can be slightly lower than the totals the frontend
  shows today. Only co-authored commits currently link one event to several
  people, mostly on GitLab and Codeberg, because GitHub scans filter by author.
- Projects with the same path on different forges are listed separately, while
  `project_count` counts them once. Making the per-person routes forge-aware is
  a separate change.
- Sorting by a count aggregates all current events on every request. Cost grows
  with stored history, not with page size.
- During a rolling update, older replicas reject `include` with `400` and return
  `404` for the new routes. Finish the backend rollout before releasing a client
  that needs them.
- Contributors are ranked by recorded events, which depend on collection
  coverage. Clients must not present the order as a measure of performance.
- No new personal data is stored or exposed. The project list does make it
  easier to see who works on the same project, so it stays behind the operator
  key. Responses contain no emails or logins. Decisions from issue
  [#10](https://github.com/project-uatu/backend/issues/10) apply to these routes.
- No migration is required.

## Validation

- Compare `sources` and `project_count` with the per-person routes, including
  people without coverage or events and people whose identifiers were removed.
- Check that the number of queries is the same for 1 and 100 people, and that
  responses without `include` are unchanged.
- Test events shared by several people or roles, the same path on two forges,
  superseded events, and events without a project.
- Test search, totals, every sort and order, ties, cursor reuse with different
  parameters, the contributor limit, contributor ranking and pagination.
- Test invalid parameters, missing credentials and the query time limit.
- Record the measurement method and results in the implementation pull request.
- Update `docs/openapi/v1.yaml` and the README. Run the repository's required
  checks, using an isolated PostgreSQL database for store tests.
