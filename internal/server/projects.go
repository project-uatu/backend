// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

// projectQueryTimeout stops slow aggregations from holding database connections.
const projectQueryTimeout = 5 * time.Second

type organizationProjectResponse struct {
	Forge            string                `json:"forge"`
	Project          string                `json:"project"`
	EventCount       int64                 `json:"event_count"`
	ContributorCount int64                 `json:"contributor_count"`
	Contributors     []contributorResponse `json:"contributors"`
}

type contributorResponse struct {
	ID          uuid.UUID `json:"id"`
	DisplayName *string   `json:"display_name,omitempty"`
	EventCount  int64     `json:"event_count"`
}

func organizationProjectsHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger, "q", "sort", "order", "limit", "cursor") {
			return
		}
		search, ok := oneQueryValue(w, r, logger, "q", false)
		if !ok {
			return
		}
		if utf8.RuneCountInString(search) > 100 {
			writeError(w, r, logger, http.StatusBadRequest, "q must not exceed 100 characters")
			return
		}
		sort, descending, ok := requestedProjectOrder(w, r, logger)
		if !ok {
			return
		}
		limit, ok := requestedLimit(w, r, logger, 50, 100)
		if !ok {
			return
		}
		filter := store.OrganizationProjectFilter{Search: search, Sort: sort, Descending: descending, Limit: limit}
		order := "asc"
		if descending {
			order = "desc"
		}
		filterKey := string(sort) + "|" + order + "|" + search
		token, ok := oneQueryValue(w, r, logger, "cursor", false)
		if !ok {
			return
		}
		if token != "" {
			cursor, err := decodePageCursor(apiKeyFromOptions(r), token, "organization_projects", filterKey)
			if err != nil || cursor.Project == "" || cursor.Forge == "" {
				writeError(w, r, logger, http.StatusBadRequest, "cursor is invalid for this query")
				return
			}
			filter.After = &store.OrganizationProjectCursor{Count: cursor.Count, Project: cursor.Project, Forge: cursor.Forge}
		}
		ctx, cancel := context.WithTimeout(r.Context(), projectQueryTimeout)
		defer cancel()
		result, err := s.OrganizationProjects(ctx, filter)
		if err != nil {
			writeProjectQueryError(w, r, logger, err, "failed to list projects")
			return
		}
		response := make([]organizationProjectResponse, 0, len(result.Projects))
		for _, item := range result.Projects {
			response = append(response, organizationProjectResponse{
				Forge: item.Forge, Project: item.Project, EventCount: item.EventCount,
				ContributorCount: item.ContributorCount, Contributors: toContributorResponses(item.Contributors),
			})
		}
		page := pageMetadata{HasMore: result.HasMore, Total: &result.Total}
		if result.HasMore {
			last := result.Projects[len(result.Projects)-1]
			next := pageCursor{Kind: "organization_projects", Filter: filterKey, Project: last.Project, Forge: last.Forge}
			switch sort {
			case store.SortByContributors:
				next.Count = last.ContributorCount
			case store.SortByEvents:
				next.Count = last.EventCount
			}
			page.NextCursor, err = encodePageCursor(apiKeyFromOptions(r), next)
			if err != nil {
				writeError(w, r, logger, http.StatusInternalServerError, "failed to encode page cursor")
				return
			}
		}
		writeResponse(w, r, logger, response, &page)
	}
}

func projectContributorsHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger, "forge", "project", "limit", "cursor") {
			return
		}
		forge, ok := oneQueryValue(w, r, logger, "forge", true)
		if !ok {
			return
		}
		project, ok := oneQueryValue(w, r, logger, "project", true)
		if !ok {
			return
		}
		if len(forge) > 253 || len(project) > 1000 {
			writeError(w, r, logger, http.StatusBadRequest, "forge or project is too long")
			return
		}
		limit, ok := requestedLimit(w, r, logger, 50, 100)
		if !ok {
			return
		}
		filterKey := forge + "\x00" + project
		token, ok := oneQueryValue(w, r, logger, "cursor", false)
		if !ok {
			return
		}
		var after *store.ProjectContributorCursor
		if token != "" {
			cursor, err := decodePageCursor(apiKeyFromOptions(r), token, "project_contributors", filterKey)
			if err != nil || cursor.ID == uuid.Nil {
				writeError(w, r, logger, http.StatusBadRequest, "cursor is invalid for this query")
				return
			}
			after = &store.ProjectContributorCursor{EventCount: cursor.Count, PersonID: cursor.ID}
		}
		ctx, cancel := context.WithTimeout(r.Context(), projectQueryTimeout)
		defer cancel()
		contributors, hasMore, err := s.ProjectContributors(ctx, forge, project, after, limit)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, r, logger, http.StatusNotFound, "project not found")
			return
		}
		if err != nil {
			writeProjectQueryError(w, r, logger, err, "failed to list project contributors")
			return
		}
		page := pageMetadata{HasMore: hasMore}
		if hasMore {
			last := contributors[len(contributors)-1]
			page.NextCursor, err = encodePageCursor(apiKeyFromOptions(r), pageCursor{
				Kind: "project_contributors", Filter: filterKey, ID: last.ID, Count: last.EventCount,
			})
			if err != nil {
				writeError(w, r, logger, http.StatusInternalServerError, "failed to encode page cursor")
				return
			}
		}
		writeResponse(w, r, logger, toContributorResponses(contributors), &page)
	}
}

func requestedProjectOrder(w http.ResponseWriter, r *http.Request, logger apiLogger) (store.ProjectSort, bool, bool) {
	raw, ok := oneQueryValue(w, r, logger, "sort", false)
	if !ok {
		return "", false, false
	}
	sort := store.ProjectSort(raw)
	switch sort {
	case "":
		sort = store.SortByContributors
	case store.SortByContributors, store.SortByEvents, store.SortByProject:
	default:
		writeError(w, r, logger, http.StatusBadRequest, "sort must be contributors, events or project")
		return "", false, false
	}
	order, ok := oneQueryValue(w, r, logger, "order", false)
	if !ok {
		return "", false, false
	}
	switch order {
	case "":
		return sort, sort != store.SortByProject, true
	case "asc", "desc":
		return sort, order == "desc", true
	default:
		writeError(w, r, logger, http.StatusBadRequest, "order must be asc or desc")
		return "", false, false
	}
}

func writeProjectQueryError(w http.ResponseWriter, r *http.Request, logger apiLogger, err error, message string) {
	logger.ErrorContext(r.Context(), "query organization projects", "request_id", r.Header.Get("X-Request-ID"), "err", err)
	if errors.Is(err, context.DeadlineExceeded) {
		writeError(w, r, logger, http.StatusServiceUnavailable, "project query took too long")
		return
	}
	writeError(w, r, logger, http.StatusInternalServerError, message)
}

func toContributorResponses(contributors []store.ProjectContributor) []contributorResponse {
	response := make([]contributorResponse, 0, len(contributors))
	for _, item := range contributors {
		response = append(response, contributorResponse{ID: item.ID, DisplayName: item.DisplayName, EventCount: item.EventCount})
	}
	return response
}
