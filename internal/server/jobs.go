// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

// jobQueryTimeout stops a slow job list from holding database connections.
const jobQueryTimeout = 5 * time.Second

type jobProgressResponse struct {
	Stage     string `json:"stage"`
	Completed *int   `json:"completed,omitempty"`
	Total     *int   `json:"total,omitempty"`
}

func listJobsHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger, "person_id", "status", "limit", "cursor") {
			return
		}
		// One time limit covers the person lookup and the list.
		ctx, cancel := context.WithTimeout(r.Context(), jobQueryTimeout)
		defer cancel()
		unavailable := func(err error, action, message string) {
			logger.ErrorContext(r.Context(), action, "request_id", r.Header.Get("X-Request-ID"), "err", err)
			if errors.Is(err, context.DeadlineExceeded) {
				writeError(w, r, logger, http.StatusServiceUnavailable, "job query took too long")
				return
			}
			writeError(w, r, logger, http.StatusInternalServerError, message)
		}
		filter := store.APIJobFilter{}
		person, ok := oneQueryValue(w, r, logger, "person_id", false)
		if !ok {
			return
		}
		if person != "" {
			personID, err := uuid.Parse(person)
			if err != nil || personID == uuid.Nil {
				writeError(w, r, logger, http.StatusBadRequest, "invalid person ID")
				return
			}
			if _, err := s.APIPersonByID(ctx, personID); errors.Is(err, store.ErrNotFound) {
				writeError(w, r, logger, http.StatusNotFound, "person not found")
				return
			} else if err != nil {
				unavailable(err, "read API person for job list", "failed to read person")
				return
			}
			filter.PersonID = personID
		}
		if filter.Status, ok = oneQueryValue(w, r, logger, "status", false); !ok {
			return
		}
		if _, given := r.URL.Query()["status"]; given && !slices.Contains(store.APIJobStatuses, filter.Status) {
			writeError(w, r, logger, http.StatusBadRequest, "status must be queued, running, succeeded, failed or canceled")
			return
		}
		if filter.Limit, ok = requestedLimit(w, r, logger, 50, 100); !ok {
			return
		}
		filterKey := person + "|" + filter.Status
		token, ok := oneQueryValue(w, r, logger, "cursor", false)
		if !ok {
			return
		}
		if token != "" {
			cursor, err := decodePageCursor(apiKeyFromOptions(r), token, "jobs", filterKey)
			if err != nil || cursor.ID == uuid.Nil || cursor.OccurredAt.IsZero() || cursor.Count < 0 || cursor.Count > 3 {
				writeError(w, r, logger, http.StatusBadRequest, "cursor is invalid for this query")
				return
			}
			filter.After = &store.APIJobCursor{Rank: int(cursor.Count), UpdatedAt: cursor.OccurredAt, ID: cursor.ID}
		}
		result, err := s.ListAPIJobs(ctx, filter)
		if err != nil {
			unavailable(err, "list API jobs", "failed to list jobs")
			return
		}
		response := make([]jobResponse, 0, len(result.Jobs))
		for _, job := range result.Jobs {
			response = append(response, toJobResponse(job))
		}
		page := pageMetadata{HasMore: result.HasMore, Totals: result.Totals}
		if result.HasMore {
			last := result.Jobs[len(result.Jobs)-1]
			page.NextCursor, err = encodePageCursor(apiKeyFromOptions(r), pageCursor{
				Kind: "jobs", Filter: filterKey, ID: last.ID, OccurredAt: last.UpdatedAt,
				Count: int64(store.APIJobRank(last.Status)),
			})
			if err != nil {
				writeError(w, r, logger, http.StatusInternalServerError, "failed to encode page cursor")
				return
			}
		}
		writeResponse(w, r, logger, response, &page)
	}
}
