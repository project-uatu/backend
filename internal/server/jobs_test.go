// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

func TestHandler_listJobs(t *testing.T) {
	personID, runningID, waitingID := uuid.New(), uuid.New(), uuid.New()
	name, empty := "Alex", ""
	created := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	next := created.Add(time.Hour)
	completed, total := 12, 50
	s := &testStore{jobPage: store.APIJobPage{
		HasMore: true,
		Totals:  map[string]int64{"running": 1, "queued": 1, "failed": 0, "succeeded": 4, "canceled": 0},
		Jobs: []store.APIJob{{
			ID: runningID, PersonID: personID, Source: "github_commits", Status: "running", Attempts: 2, MaxAttempts: 10,
			CreatedAt: created, UpdatedAt: created.Add(time.Minute), Forge: "github.com", DisplayName: &name,
			ScanMode: "backfill", Progress: &store.APIJobProgress{Stage: "commits", Completed: &completed, Total: &total},
		}, {
			ID: waitingID, PersonID: personID, Source: "github_history", Status: "queued", Attempts: 1, MaxAttempts: 10,
			CreatedAt: created, UpdatedAt: created, Forge: "github.com", DisplayName: &empty, ScanMode: "incremental",
			NextAttemptAt: &next, WaitingFor: "rate_limit", Progress: &store.APIJobProgress{Stage: "contributions"},
		}},
	}}
	handler := NewHandler(s, testLogger(), testOptions())
	path := "/v1/jobs?person_id=" + personID.String() + "&status=running"
	res := serve(t, handler, path)
	want := `{"data":[{"id":"` + runningID.String() + `","person_id":"` + personID.String() +
		`","source":"github_commits","status":"running","attempts":2,"max_attempts":10,` +
		`"created_at":"2026-12-25T10:00:00Z","updated_at":"2026-12-25T10:01:00Z","forge":"github.com",` +
		`"display_name":"Alex","scan_mode":"backfill","progress":{"stage":"commits","completed":12,"total":50}},` +
		`{"id":"` + waitingID.String() + `","person_id":"` + personID.String() +
		`","source":"github_history","status":"queued","attempts":1,"max_attempts":10,` +
		`"created_at":"2026-12-25T10:00:00Z","updated_at":"2026-12-25T10:00:00Z","forge":"github.com",` +
		`"scan_mode":"incremental","next_attempt_at":"2026-12-25T11:00:00Z","waiting_for":"rate_limit",` +
		`"progress":{"stage":"contributions"}}],"page":{"next_cursor":`
	if res.Code != http.StatusOK || !strings.HasPrefix(res.Body.String(), want) {
		t.Fatalf("GET %s = %d %s, want 200 starting %s", path, res.Code, res.Body, want)
	}
	if totals := `"totals":{"canceled":0,"failed":0,"queued":1,"running":1,"succeeded":4}`; !strings.Contains(res.Body.String(), totals) {
		t.Errorf("GET %s = %s, want %s", path, res.Body, totals)
	}
	for _, hidden := range []string{"cursor\":\"{", "last_error", "lease", "repository"} {
		if strings.Contains(res.Body.String(), hidden) {
			t.Errorf("GET %s exposes %q: %s", path, hidden, res.Body)
		}
	}
	if len(s.jobFilters) != 1 || s.jobFilters[0].PersonID != personID || s.jobFilters[0].Status != "running" ||
		s.jobFilters[0].Limit != 50 || s.jobFilters[0].After != nil {
		t.Fatalf("job filters = %+v, want the person, the status and limit 50", s.jobFilters)
	}

	cursor := nextCursor(t, res)
	if res := serve(t, handler, path+"&cursor="+cursor); res.Code != http.StatusOK {
		t.Fatalf("GET next page status = %d, want 200", res.Code)
	}
	wantAfter := store.APIJobCursor{Rank: 1, UpdatedAt: created, ID: waitingID}
	if after := s.jobFilters[1].After; after == nil || *after != wantAfter {
		t.Errorf("job cursor = %+v, want the last job %+v", after, wantAfter)
	}
	for _, other := range []string{
		"/v1/jobs?person_id=" + personID.String(), "/v1/jobs?status=running",
		"/v1/jobs?person_id=" + personID.String() + "&status=failed", "/v1/jobs",
	} {
		separator := "?"
		if strings.Contains(other, "?") {
			separator = "&"
		}
		if res := serve(t, handler, other+separator+"cursor="+cursor); res.Code != http.StatusBadRequest {
			t.Errorf("GET %s with another query's cursor status = %d, want 400", other, res.Code)
		}
	}

	if res := serve(t, handler, "/v1/jobs"); res.Code != http.StatusOK {
		t.Fatalf("GET /v1/jobs status = %d, want 200", res.Code)
	}
	if last := s.jobFilters[len(s.jobFilters)-1]; last.PersonID != uuid.Nil || last.Status != "" {
		t.Errorf("GET /v1/jobs filter = %+v, want the whole organization", last)
	}
}

func TestHandler_listJobsRejectsInvalidRequests(t *testing.T) {
	person := "person_id=" + uuid.NewString()
	tests := []struct {
		path      string
		err       error
		personErr error
		status    int
		code      string
		calls     int
	}{
		{path: "/v1/jobs?person_id=nope", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?person_id=" + uuid.Nil.String(), status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?status=waiting", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?status=", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?status=queued&status=failed", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?limit=101", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?limit=0", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?cursor=nope", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?source=github_history", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/jobs?" + person, personErr: store.ErrNotFound, status: http.StatusNotFound, code: "not_found"},
		{path: "/v1/jobs?" + person, personErr: errors.New("database failed"), status: http.StatusInternalServerError, code: "internal_error"},
		{path: "/v1/jobs?" + person, personErr: fmt.Errorf("query: %w", context.DeadlineExceeded), status: http.StatusServiceUnavailable, code: "unavailable"},
		{path: "/v1/jobs", err: errors.New("database failed"), status: http.StatusInternalServerError, code: "internal_error", calls: 1},
		{path: "/v1/jobs", err: fmt.Errorf("query: %w", context.DeadlineExceeded), status: http.StatusServiceUnavailable, code: "unavailable", calls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			s := &testStore{jobErr: tt.err, apiPersonErr: tt.personErr}
			handler := NewHandler(s, testLogger(), testOptions())
			res := serve(t, handler, tt.path)
			if res.Code != tt.status || !strings.Contains(res.Body.String(), `"code":"`+tt.code+`"`) {
				t.Errorf("GET %s = %d %s, want %d with code %s", tt.path, res.Code, res.Body, tt.status, tt.code)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("GET %s exposed an internal error: %s", tt.path, res.Body)
			}
			if len(s.jobFilters) != tt.calls {
				t.Errorf("GET %s store calls = %d, want %d", tt.path, len(s.jobFilters), tt.calls)
			}
			unauthenticated := httptest.NewRecorder()
			handler.ServeHTTP(unauthenticated, httptest.NewRequest(http.MethodGet, tt.path, nil))
			if unauthenticated.Code != http.StatusUnauthorized {
				t.Errorf("GET %s without a key status = %d, want 401", tt.path, unauthenticated.Code)
			}
		})
	}
}

func TestHandler_listJobsBoundsTheQuery(t *testing.T) {
	s := &timedJobStore{}
	if res := serve(t, NewHandler(s, testLogger(), testOptions()), "/v1/jobs"); res.Code != http.StatusOK {
		t.Fatalf("GET /v1/jobs status = %d, want 200", res.Code)
	}
	if s.timeout <= 0 || s.timeout > jobQueryTimeout {
		t.Errorf("GET /v1/jobs query timeout = %s, want at most %s", s.timeout, jobQueryTimeout)
	}
}

type timedJobStore struct {
	testStore
	timeout time.Duration
}

func (s *timedJobStore) ListAPIJobs(ctx context.Context, _ store.APIJobFilter) (store.APIJobPage, error) {
	if deadline, ok := ctx.Deadline(); ok {
		s.timeout = time.Until(deadline)
	}
	return store.APIJobPage{}, nil
}
