// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const contributorPreviewSize = 10

// ProjectSort selects the value that orders organization projects.
type ProjectSort string

const (
	// SortByContributors orders projects by their number of contributors.
	SortByContributors ProjectSort = "contributors"
	// SortByEvents orders projects by their number of distinct events.
	SortByEvents ProjectSort = "events"
	// SortByProject orders projects by name.
	SortByProject ProjectSort = "project"
)

// OrganizationProjectCursor identifies the last project in a page. Count holds
// the sorted count and is unused when sorting by project name.
type OrganizationProjectCursor struct {
	Count   int64
	Project string
	Forge   string
}

// OrganizationProjectFilter selects projects across all tracked people.
type OrganizationProjectFilter struct {
	Search     string
	Sort       ProjectSort
	Descending bool
	After      *OrganizationProjectCursor
	Limit      int
}

// ProjectContributor is a person and their distinct events in one project.
type ProjectContributor struct {
	ID          uuid.UUID `json:"id"`
	DisplayName *string   `json:"display_name"`
	EventCount  int64     `json:"event_count"`
}

// OrganizationProject is a project on one forge with its top contributors.
type OrganizationProject struct {
	Forge            string
	Project          string
	EventCount       int64
	ContributorCount int64
	Contributors     []ProjectContributor
}

// OrganizationProjectPage contains a bounded page and the number of projects
// that match the filter across all pages.
type OrganizationProjectPage struct {
	Projects []OrganizationProject
	Total    int64
	HasMore  bool
}

// ProjectContributorCursor identifies the last contributor in a page.
type ProjectContributorCursor struct {
	EventCount int64
	PersonID   uuid.UUID
}

// OrganizationProjects returns a keyset-paginated list of projects recorded for
// all tracked people. An event shared by several people counts once.
func (s *Store) OrganizationProjects(ctx context.Context, filter OrganizationProjectFilter) (_ OrganizationProjectPage, projectsErr error) {
	if filter.Limit < 1 || filter.Limit > 100 {
		return OrganizationProjectPage{}, errors.New("organization project limit must be between 1 and 100")
	}
	order, after, err := projectOrder(filter.Sort, filter.Descending)
	if err != nil {
		return OrganizationProjectPage{}, err
	}
	var afterCount, afterProject, afterForge any
	if filter.After != nil {
		afterCount, afterProject, afterForge = filter.After.Count, filter.After.Project, filter.After.Forge
	}
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return OrganizationProjectPage{}, fmt.Errorf("begin organization project query: %w", err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			projectsErr = errors.Join(projectsErr, fmt.Errorf("rollback organization project query: %w", err))
		}
	}()
	// The query reads every event link. Reading them in index order avoids
	// sorting them on disk, but PostgreSQL overestimates the number of groups and
	// prefers the sort. Compiling the query costs more than it saves. Both
	// settings end with the transaction.
	if _, err := tx.Exec(ctx, "SELECT set_config('enable_sort', 'off', true), set_config('jit', 'off', true)"); err != nil {
		return OrganizationProjectPage{}, fmt.Errorf("configure organization project query: %w", err)
	}
	// Links arrive grouped by event, so comparing each with the one before it
	// counts a shared event once per person and once per project.
	// order and after are fixed fragments chosen above, never request values.
	rows, err := tx.Query(ctx, `
		WITH links AS (
			SELECT ep.person_id, ne.project, re.forge_instance_id,
			       lag(ep.person_id) OVER (PARTITION BY ep.normalized_event_id
			                               ORDER BY ep.person_id, ep.role) AS previous_person_id
			FROM event_people ep
			JOIN normalized_events ne ON ne.id = ep.normalized_event_id
			JOIN identity_assignments ia
			  ON ia.claim_id = ep.identity_claim_id AND ia.person_id = ep.person_id
			JOIN raw_events re ON re.id = ne.raw_event_id
			WHERE ne.is_current AND ne.project <> ''
		), contributors AS MATERIALIZED (
			SELECT person_id, project, forge_instance_id,
			       count(*) FILTER (WHERE previous_person_id IS DISTINCT FROM person_id) AS event_count,
			       count(*) FILTER (WHERE previous_person_id IS NULL) AS first_links
			FROM links
			GROUP BY person_id, project, forge_instance_id
		), matching_people AS (
			SELECT p.id
			FROM persons p
			WHERE position(lower($1) in lower(COALESCE(p.display_name, ''))) > 0
			   OR EXISTS (
			       SELECT 1 FROM identity_assignments search_ia
			       JOIN identity_keys search_ik ON search_ik.id = search_ia.identity_key_id
			       WHERE search_ia.person_id = p.id AND search_ik.kind = 'login'
			         AND position(lower($1) in lower(search_ik.value)) > 0
			   )
		), matches AS (
			SELECT c.forge_instance_id, c.project, count(*) AS contributor_count,
			       sum(c.first_links)::bigint AS event_count
			FROM contributors c
			GROUP BY c.forge_instance_id, c.project
			HAVING $1 = '' OR position(lower($1) in lower(c.project)) > 0
			    OR bool_or(c.person_id IN (SELECT id FROM matching_people))
		), projects AS MATERIALIZED (
			SELECT m.forge_instance_id, regexp_replace(fi.base_url, '^https?://', '') AS forge,
			       m.project, m.contributor_count, m.event_count
			FROM matches m
			JOIN forge_instances fi ON fi.id = m.forge_instance_id
		), page AS (
			SELECT *, row_number() OVER (ORDER BY `+order+`) AS position
			FROM projects
			WHERE $3::text IS NULL OR `+after+`
			ORDER BY `+order+`
			LIMIT $5
		), previews AS MATERIALIZED (
			SELECT position, jsonb_agg(jsonb_build_object(
			           'id', person_id, 'display_name', display_name, 'event_count', event_count
			       ) ORDER BY rank) AS contributors
			FROM (
				SELECT page.position, c.person_id, p.display_name, c.event_count,
				       row_number() OVER (PARTITION BY page.position
				                          ORDER BY c.event_count DESC, c.person_id) AS rank
				FROM page
				JOIN contributors c USING (forge_instance_id, project)
				JOIN persons p ON p.id = c.person_id
			) ranked
			WHERE rank <= $6
			GROUP BY position
		)
		SELECT t.total, page.forge, page.project, page.event_count, page.contributor_count, previews.contributors
		FROM (SELECT count(*) AS total FROM projects) t
		LEFT JOIN page ON true
		LEFT JOIN previews USING (position)
		ORDER BY page.position`,
		filter.Search, afterCount, afterProject, afterForge, filter.Limit+1, contributorPreviewSize)
	if err != nil {
		return OrganizationProjectPage{}, fmt.Errorf("query organization projects: %w", err)
	}
	defer rows.Close()
	page := OrganizationProjectPage{Projects: make([]OrganizationProject, 0, filter.Limit+1)}
	for rows.Next() {
		// The total is returned even when no project follows the cursor.
		var forge, project *string
		var events, contributors *int64
		var preview []ProjectContributor
		if err := rows.Scan(&page.Total, &forge, &project, &events, &contributors, &preview); err != nil {
			return OrganizationProjectPage{}, fmt.Errorf("scan organization project: %w", err)
		}
		if forge == nil || project == nil || events == nil || contributors == nil {
			continue
		}
		page.Projects = append(page.Projects, OrganizationProject{
			Forge: *forge, Project: *project, EventCount: *events,
			ContributorCount: *contributors, Contributors: preview,
		})
	}
	if err := rows.Err(); err != nil {
		return OrganizationProjectPage{}, fmt.Errorf("iterate organization projects: %w", err)
	}
	page.HasMore = len(page.Projects) > filter.Limit
	if page.HasMore {
		page.Projects = page.Projects[:filter.Limit]
	}
	return page, nil
}

// projectOrder returns the SQL ordering and the matching keyset condition.
func projectOrder(sort ProjectSort, descending bool) (order, after string, err error) {
	direction, comparison := "ASC", ">"
	if descending {
		direction, comparison = "DESC", "<"
	}
	var column string
	switch sort {
	case SortByContributors:
		column = "contributor_count"
	case SortByEvents:
		column = "event_count"
	case SortByProject:
		return "project " + direction + ", forge",
			"(project " + comparison + " $3 OR (project = $3 AND forge > $4)) AND $2::bigint IS NOT NULL", nil
	default:
		return "", "", fmt.Errorf("unknown project sort %q", sort)
	}
	return column + " " + direction + ", project, forge",
		"(" + column + " " + comparison + " $2::bigint OR (" + column + " = $2 AND (project, forge) > ($3, $4)))", nil
}

// ProjectContributors returns a keyset-paginated list of the people who
// contributed to one project, with the most active people first.
func (s *Store) ProjectContributors(ctx context.Context, forge, project string, after *ProjectContributorCursor, limit int) ([]ProjectContributor, bool, error) {
	if forge == "" || project == "" || limit < 1 || limit > 100 {
		return nil, false, errors.New("contributor query requires a forge, a project and a limit from 1 to 100")
	}
	var afterCount, afterPerson any
	if after != nil {
		afterCount, afterPerson = after.EventCount, after.PersonID
	}
	rows, err := s.db.Query(ctx, `
		SELECT person_id, display_name, event_count
		FROM (
			SELECT ep.person_id, p.display_name, count(DISTINCT ne.id) AS event_count
			FROM normalized_events ne
			JOIN raw_events re ON re.id = ne.raw_event_id
			JOIN forge_instances fi ON fi.id = re.forge_instance_id
			JOIN event_people ep ON ep.normalized_event_id = ne.id
			JOIN identity_assignments ia
			  ON ia.claim_id = ep.identity_claim_id AND ia.person_id = ep.person_id
			JOIN persons p ON p.id = ep.person_id
			WHERE ne.is_current AND ne.project = $2
			  AND regexp_replace(fi.base_url, '^https?://', '') = $1
			GROUP BY ep.person_id, p.display_name
		) contributors
		WHERE $3::bigint IS NULL OR event_count < $3 OR (event_count = $3 AND person_id > $4::uuid)
		ORDER BY event_count DESC, person_id
		LIMIT $5`, forge, project, afterCount, afterPerson, limit+1)
	if err != nil {
		return nil, false, fmt.Errorf("query project contributors: %w", err)
	}
	contributors, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ProjectContributor, error) {
		var item ProjectContributor
		err := row.Scan(&item.ID, &item.DisplayName, &item.EventCount)
		return item, err
	})
	if err != nil {
		return nil, false, fmt.Errorf("read project contributors: %w", err)
	}
	if len(contributors) == 0 && after == nil {
		return nil, false, fmt.Errorf("project %s on %s: %w", project, forge, ErrNotFound)
	}
	hasMore := len(contributors) > limit
	if hasMore {
		contributors = contributors[:limit]
	}
	return contributors, hasMore, nil
}
