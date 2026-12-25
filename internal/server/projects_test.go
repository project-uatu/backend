// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type projectStore struct {
	testStore
	filter       store.OrganizationProjectFilter
	after        *store.ProjectContributorCursor
	page         store.OrganizationProjectPage
	contributors []store.ProjectContributor
	hasMore      bool
	projectErr   error
	timeout      time.Duration
}

func (s *projectStore) OrganizationProjects(ctx context.Context, filter store.OrganizationProjectFilter) (store.OrganizationProjectPage, error) {
	s.calls++
	s.filter = filter
	if deadline, ok := ctx.Deadline(); ok {
		s.timeout = time.Until(deadline)
	}
	return s.page, s.projectErr
}

func (s *projectStore) ProjectContributors(_ context.Context, _, _ string, after *store.ProjectContributorCursor, _ int) ([]store.ProjectContributor, bool, error) {
	s.calls++
	s.after = after
	return s.contributors, s.hasMore, s.projectErr
}

func nextCursor(t *testing.T, res *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Page struct {
			NextCursor string `json:"next_cursor"`
		} `json:"page"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode page: %v", err)
	}
	if body.Page.NextCursor == "" {
		t.Fatalf("response has no next cursor: %s", res.Body)
	}
	return url.QueryEscape(body.Page.NextCursor)
}

func TestHandler_organizationProjects(t *testing.T) {
	personID := uuid.New()
	name := "Alex"
	s := &projectStore{page: store.OrganizationProjectPage{Total: 7, HasMore: true, Projects: []store.OrganizationProject{{
		Forge: "github.com", Project: "acme/tools", EventCount: 9, ContributorCount: 2,
		Contributors: []store.ProjectContributor{{ID: personID, DisplayName: &name, EventCount: 5}},
	}}}}
	handler := NewHandler(s, testLogger(), testOptions())
	res := serve(t, handler, "/v1/projects?q=acme")
	want := `{"data":[{"forge":"github.com","project":"acme/tools","event_count":9,"contributor_count":2,"contributors":[{"id":"` +
		personID.String() + `","display_name":"Alex","event_count":5}]}],"page":{"next_cursor":`
	if res.Code != http.StatusOK || !strings.HasPrefix(res.Body.String(), want) || !strings.Contains(res.Body.String(), `"total":7`) {
		t.Fatalf("GET /v1/projects = %d %s, want 200 starting %s", res.Code, res.Body, want)
	}
	if s.filter.Sort != store.SortByContributors || !s.filter.Descending || s.filter.Limit != 50 || s.filter.Search != "acme" {
		t.Errorf("GET /v1/projects filter = %+v, want default order, limit 50 and search", s.filter)
	}
	if s.timeout <= 0 || s.timeout > projectQueryTimeout {
		t.Errorf("GET /v1/projects query timeout = %s, want at most %s", s.timeout, projectQueryTimeout)
	}
	cursor := nextCursor(t, res)
	if res := serve(t, handler, "/v1/projects?q=acme&cursor="+cursor); res.Code != http.StatusOK {
		t.Fatalf("GET /v1/projects next page status = %d, want 200", res.Code)
	}
	if after := s.filter.After; after == nil || *after != (store.OrganizationProjectCursor{Count: 2, Project: "acme/tools", Forge: "github.com"}) {
		t.Errorf("GET /v1/projects cursor = %+v, want the last project", after)
	}
	for _, query := range []string{"q=other&", "q=acme&sort=events&", "q=acme&order=asc&", ""} {
		if res := serve(t, handler, "/v1/projects?"+query+"cursor="+cursor); res.Code != http.StatusBadRequest {
			t.Errorf("GET /v1/projects?%s with another query's cursor status = %d, want 400", query, res.Code)
		}
	}
}

func TestHandler_organizationProjectsOrder(t *testing.T) {
	tests := []struct {
		query      string
		sort       store.ProjectSort
		descending bool
	}{
		{"", store.SortByContributors, true},
		{"?sort=events", store.SortByEvents, true},
		{"?sort=events&order=asc", store.SortByEvents, false},
		{"?sort=project", store.SortByProject, false},
		{"?sort=project&order=desc", store.SortByProject, true},
	}
	for _, tt := range tests {
		s := &projectStore{}
		res := serve(t, NewHandler(s, testLogger(), testOptions()), "/v1/projects"+tt.query)
		if res.Code != http.StatusOK || s.filter.Sort != tt.sort || s.filter.Descending != tt.descending {
			t.Errorf("GET /v1/projects%s = %d, filter %+v; want sort %s descending %t", tt.query, res.Code, s.filter, tt.sort, tt.descending)
		}
		if want := `{"data":[],"page":{"has_more":false,"total":0}}` + "\n"; res.Body.String() != want {
			t.Errorf("GET /v1/projects%s body = %s, want %s", tt.query, res.Body, want)
		}
	}
}

func TestHandler_projectContributors(t *testing.T) {
	personID := uuid.New()
	s := &projectStore{contributors: []store.ProjectContributor{{ID: personID, EventCount: 4}}, hasMore: true}
	handler := NewHandler(s, testLogger(), testOptions())
	path := "/v1/projects/contributors?forge=gitlab.com&project=group%2Fsub%2Fapp"
	res := serve(t, handler, path)
	if want := `{"data":[{"id":"` + personID.String() + `","event_count":4}],"page":`; res.Code != http.StatusOK || !strings.HasPrefix(res.Body.String(), want) {
		t.Fatalf("GET %s = %d %s, want 200 starting %s", path, res.Code, res.Body, want)
	}
	cursor := nextCursor(t, res)
	if res := serve(t, handler, path+"&cursor="+cursor); res.Code != http.StatusOK || s.after == nil ||
		*s.after != (store.ProjectContributorCursor{EventCount: 4, PersonID: personID}) {
		t.Errorf("GET %s next page = %d, cursor %+v; want the last contributor", path, res.Code, s.after)
	}
	other := "/v1/projects/contributors?forge=github.com&project=group%2Fsub%2Fapp&cursor=" + cursor
	if res := serve(t, handler, other); res.Code != http.StatusBadRequest {
		t.Errorf("GET %s status = %d, want 400", other, res.Code)
	}
}

func TestHandler_projectRoutesRejectInvalidRequests(t *testing.T) {
	const contributors = "/v1/projects/contributors?forge=github.com&project=acme%2Ftools"
	tests := []struct {
		path   string
		err    error
		status int
		code   string
		calls  int
	}{
		{path: "/v1/projects?sort=name", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects?order=up", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects?limit=101", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects?cursor=nope", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects?from=2026-01-01T00:00:00Z", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects?q=" + strings.Repeat("a", 101), status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects/contributors?forge=github.com", status: http.StatusBadRequest, code: "invalid_request"},
		{path: "/v1/projects/contributors?project=acme%2Ftools", status: http.StatusBadRequest, code: "invalid_request"},
		{path: contributors + "&limit=0", status: http.StatusBadRequest, code: "invalid_request"},
		{path: contributors, err: store.ErrNotFound, status: http.StatusNotFound, code: "not_found", calls: 1},
		{path: contributors, err: errors.New("database failed"), status: http.StatusInternalServerError, code: "internal_error", calls: 1},
		{path: "/v1/projects", err: errors.New("database failed"), status: http.StatusInternalServerError, code: "internal_error", calls: 1},
		{path: "/v1/projects", err: fmt.Errorf("query: %w", context.DeadlineExceeded), status: http.StatusServiceUnavailable, code: "unavailable", calls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			s := &projectStore{projectErr: tt.err}
			handler := NewHandler(s, testLogger(), testOptions())
			res := serve(t, handler, tt.path)
			if res.Code != tt.status || !strings.Contains(res.Body.String(), `"code":"`+tt.code+`"`) {
				t.Errorf("GET %s = %d %s, want %d with code %s", tt.path, res.Code, res.Body, tt.status, tt.code)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("GET %s exposed an internal error: %s", tt.path, res.Body)
			}
			if s.calls != tt.calls {
				t.Errorf("GET %s store calls = %d, want %d", tt.path, s.calls, tt.calls)
			}
			unauthenticated := httptest.NewRecorder()
			handler.ServeHTTP(unauthenticated, httptest.NewRequest(http.MethodGet, tt.path, nil))
			if unauthenticated.Code != http.StatusUnauthorized {
				t.Errorf("GET %s without a key status = %d, want 401", tt.path, unauthenticated.Code)
			}
		})
	}
}
