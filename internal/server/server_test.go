// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type testStore struct {
	apiStore
	entries        []store.TimelineEntry
	coverage       []store.CoverageInterval
	counts         []store.ContributionCount
	err            error
	readyErr       error
	apiPersonErr   error
	createErr      error
	identifiersErr error
	enqueueErr     error
	jobErr         error
	forge          store.ForgeInstance
	createdPerson  store.Person
	createdJob     store.CollectionJob
	apiJob         store.APIJob
	jobPage        store.APIJobPage
	jobFilters     []store.APIJobFilter
	createCalls    int
	jobCalls       int
	updateCalls    int
	enqueueCalls   int
	forgeWrites    int
	lastForge      store.ForgeInstance
	queuedKey      string
	person         uuid.UUID
	from           time.Time
	to             time.Time
	limit          int
	calls          int
	people         []store.APIPerson
	sources        map[uuid.UUID][]store.APISourceCoverage
	projectCounts  map[uuid.UUID]int64
	fieldCalls     int
}

const testAPIKey = "01234567890123456789012345678901"

func testOptions() Options {
	return Options{APIKey: testAPIKey, CORSOrigins: []string{"https://frontend.example"}}
}

func (s *testStore) Ready(context.Context) error { return s.readyErr }

func (s *testStore) CoverageForPerson(_ context.Context, person uuid.UUID, from, to time.Time) ([]store.CoverageInterval, error) {
	s.calls++
	s.person, s.from, s.to = person, from, to
	return s.coverage, s.err
}

func (s *testStore) ContributionCounts(_ context.Context, person uuid.UUID, from, to time.Time) ([]store.ContributionCount, error) {
	s.calls++
	s.person, s.from, s.to = person, from, to
	return s.counts, s.err
}

func (s *testStore) ActivityPage(_ context.Context, filter store.ActivityFilter) (store.ActivityPage, error) {
	s.calls++
	s.person, s.from, s.to, s.limit = filter.PersonID, filter.From, filter.To, filter.Limit
	return store.ActivityPage{Entries: s.entries}, s.err
}

func (s *testStore) APIPersonByID(_ context.Context, personID uuid.UUID) (store.APIPerson, error) {
	return store.APIPerson{ID: personID}, s.apiPersonErr
}

func (s *testStore) PersonSourceCoverage(context.Context, uuid.UUID) ([]store.APISourceCoverage, error) {
	return nil, nil
}

func (s *testStore) ListAPIPersons(_ context.Context, _ string, _ uuid.UUID, limit int) ([]store.APIPerson, bool, error) {
	s.limit = limit
	return s.people, false, nil
}

func (s *testStore) SourceCoverageByPerson(_ context.Context, ids []uuid.UUID) (map[uuid.UUID][]store.APISourceCoverage, error) {
	s.fieldCalls++
	if len(ids) != len(s.people) {
		return nil, errors.New("source coverage was not requested for the whole page")
	}
	return s.sources, s.err
}

func (s *testStore) ProjectCountByPerson(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]int64, error) {
	s.fieldCalls++
	if len(ids) != len(s.people) {
		return nil, errors.New("project counts were not requested for the whole page")
	}
	return s.projectCounts, s.err
}

func (s *testStore) CreateOnboardedPerson(_ context.Context, forge store.ForgeInstance, displayName, _ string, _ []string) (store.Person, store.CollectionJob, error) {
	s.createCalls++
	s.lastForge = forge
	if s.createErr != nil {
		return store.Person{}, store.CollectionJob{}, s.createErr
	}
	if forge.ID == uuid.Nil {
		s.forge = forge
		s.forge.ID = uuid.New()
		s.forgeWrites++
	}
	person := s.createdPerson
	if person.ID == uuid.Nil {
		person.ID = uuid.New()
		person.DisplayName = &displayName
		person.CreatedAt = time.Now().UTC()
		s.createdPerson = person
	}
	job := s.createdJob
	if job.ID == uuid.Nil {
		job.ID = uuid.New()
		job.PersonID = person.ID
		job.SourceKey = store.SourceGitHubHistory
		job.Status = "queued"
		job.MaxAttempts = 10
		job.CreatedAt = time.Now().UTC()
		job.UpdatedAt = job.CreatedAt
		s.createdJob = job
	}
	return person, job, nil
}

func (s *testStore) ListAPIJobs(_ context.Context, filter store.APIJobFilter) (store.APIJobPage, error) {
	s.jobFilters = append(s.jobFilters, filter)
	return s.jobPage, s.jobErr
}

func (s *testStore) APIJobByID(_ context.Context, jobID uuid.UUID) (store.APIJob, error) {
	s.jobCalls++
	if s.jobErr != nil {
		return store.APIJob{}, s.jobErr
	}
	job := s.apiJob
	if job.ID == uuid.Nil {
		job = store.APIJob{
			ID: jobID, PersonID: s.createdPerson.ID, Source: store.SourceGitHubHistory,
			Status: "queued", MaxAttempts: 10, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		}
	}
	return job, nil
}

func (s *testStore) FindForgeForHost(_ context.Context, host string) (store.ForgeInstance, store.SourceProfile, error) {
	profile, ok := store.ProfileForHost(host)
	if !ok {
		return store.ForgeInstance{}, store.SourceProfile{}, store.ErrUnknownForge
	}
	if s.forge.ID == uuid.Nil {
		return store.ForgeInstance{}, profile, store.ErrNotFound
	}
	forge := s.forge
	forge.Provider, forge.BaseURL = profile.Provider, profile.BaseURL
	return forge, profile, nil
}

func (s *testStore) UpdatePersonIdentifiersForForge(_ context.Context, _ uuid.UUID, forge store.ForgeInstance, _, _ []store.APIIdentity) error {
	s.updateCalls++
	if s.identifiersErr != nil {
		return s.identifiersErr
	}
	if forge.ID == uuid.Nil {
		s.forge = forge
		s.forge.ID = uuid.New()
		s.forgeWrites++
	}
	return nil
}

func (s *testStore) EnqueueHistoryWithKey(_ context.Context, personID, _ uuid.UUID, key string) (store.CollectionJob, error) {
	s.enqueueCalls++
	if s.enqueueErr != nil {
		return store.CollectionJob{}, s.enqueueErr
	}
	s.queuedKey = key
	job := s.createdJob
	if job.ID == uuid.Nil {
		job.ID = uuid.New()
		job.PersonID = personID
		job.SourceKey = store.SourceGitHubHistory
		s.createdJob = job
	}
	return job, nil
}

func TestHandler_activity(t *testing.T) {
	personID := uuid.New()
	entry := store.TimelineEntry{
		EventID: uuid.New(), Kind: "issue_opened", Role: "author",
		OccurredAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Project:    "owner/repo", Title: "A contribution", URL: "https://github.com/owner/repo/issues/1",
	}
	tests := []struct {
		name         string
		path         string
		store        *testStore
		status       int
		body         string
		errorMessage string
		wantCalls    int
		wantLimit    int
	}{
		{
			name:      "stored activity",
			path:      "/v1/persons/" + personID.String() + "/activity?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
			store:     &testStore{entries: []store.TimelineEntry{entry}},
			status:    http.StatusOK,
			body:      `{"data":[{"event_id":"` + entry.EventID.String() + `","kind":"issue_opened","role":"author","occurred_at":"2026-01-02T03:04:05Z","project":"owner/repo","title":"A contribution","url":"https://github.com/owner/repo/issues/1"}],"page":{"has_more":false}}` + "\n",
			wantCalls: 1, wantLimit: 100,
		},
		{
			name:  "invalid person",
			path:  "/v1/persons/nope/activity?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
			store: &testStore{}, status: http.StatusBadRequest,
			errorMessage: "invalid person ID",
		},
		{
			name:  "missing range",
			path:  "/v1/persons/" + personID.String() + "/activity",
			store: &testStore{}, status: http.StatusBadRequest,
			errorMessage: "from is required",
		},
		{
			name:  "invalid limit",
			path:  "/v1/persons/" + personID.String() + "/activity?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z&limit=501",
			store: &testStore{}, status: http.StatusBadRequest,
			errorMessage: "limit must be between 1 and 500",
		},
		{
			name:  "duplicate range parameter",
			path:  "/v1/persons/" + personID.String() + "/activity?from=2026-01-01T00:00:00Z&from=2026-01-02T00:00:00Z&to=2026-02-01T00:00:00Z",
			store: &testStore{}, status: http.StatusBadRequest,
			errorMessage: "from must be provided once",
		},
		{
			name:  "store failure",
			path:  "/v1/persons/" + personID.String() + "/activity?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
			store: &testStore{err: errors.New("database failed")}, status: http.StatusInternalServerError,
			errorMessage: "failed to read activity", wantCalls: 1, wantLimit: 100,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := serve(t, NewHandler(tt.store, testLogger(), testOptions()), tt.path)
			if res.Code != tt.status {
				t.Errorf("GET %s status = %d, want %d", tt.path, res.Code, tt.status)
			}
			if tt.errorMessage != "" {
				var response struct {
					Error struct {
						Code      string `json:"code"`
						Message   string `json:"message"`
						RequestID string `json:"request_id"`
					} `json:"error"`
				}
				if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
					t.Fatalf("decode error response: %v", err)
				}
				if response.Error.Message != tt.errorMessage || response.Error.RequestID == "" {
					t.Errorf("GET %s error = %+v, want message %q and request ID", tt.path, response.Error, tt.errorMessage)
				}
			} else if got := res.Body.String(); got != tt.body {
				t.Errorf("GET %s body = %q, want %q", tt.path, got, tt.body)
			}
			if got := tt.store.calls; got != tt.wantCalls {
				t.Errorf("GET %s store calls = %d, want %d", tt.path, got, tt.wantCalls)
			}
			if tt.wantCalls > 0 && tt.store.limit != tt.wantLimit {
				t.Errorf("Timeline limit = %d, want %d", tt.store.limit, tt.wantLimit)
			}
		})
	}
}

type deadlineStore struct {
	testStore
	deadline time.Time
}

func (s *deadlineStore) ListAPIPersons(ctx context.Context, _ string, _ uuid.UUID, _ int) ([]store.APIPerson, bool, error) {
	s.deadline, _ = ctx.Deadline()
	return nil, false, ctx.Err()
}

func TestHandler_databaseDeadline(t *testing.T) {
	s := &deadlineStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	call := func(ctx context.Context) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/persons", nil)
		req.Header.Set("Authorization", "Bearer "+testAPIKey)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		return res.Code
	}
	start := time.Now()
	if status := call(t.Context()); status != http.StatusOK || s.deadline.Before(start) || s.deadline.After(time.Now().Add(apiTimeout)) {
		t.Fatalf("GET persons = %d with deadline %v, want 200 with bounded deadline", status, s.deadline)
	}
	ctx, cancel := context.WithDeadline(t.Context(), start)
	defer cancel()
	if status := call(ctx); status != http.StatusServiceUnavailable || !s.deadline.Equal(start) {
		t.Errorf("GET persons = %d with deadline %v, want 503 with caller deadline %v", status, s.deadline, start)
	}
}

func TestHandler_createPerson(t *testing.T) {
	s := &testStore{}
	req := httptest.NewRequest(http.MethodPost, "/v1/persons", strings.NewReader(
		`{"login":"octocat","display_name":"Octo Cat","emails":["octo@example.com"]}`))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusCreated {
		t.Fatalf("POST /v1/persons status = %d, want %d: %s", res.Code, http.StatusCreated, res.Body.String())
	}
	if s.createCalls != 1 || res.Header().Get("Location") == "" {
		t.Errorf("POST /v1/persons calls/location = %d/%q, want one call and job Location", s.createCalls, res.Header().Get("Location"))
	}
	if got := res.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("POST /v1/persons Content-Type = %q, want application/json", got)
	}
	if strings.Contains(res.Body.String(), "octo@example.com") || strings.Contains(res.Body.String(), `"octocat"`) {
		t.Errorf("POST /v1/persons exposed identity values: %s", res.Body.String())
	}

	invalid := &testStore{}
	badRequest := httptest.NewRequest(http.MethodPost, "/v1/persons", strings.NewReader(
		`{"login":"octocat","extra":"not allowed"}`))
	badRequest.Header.Set("Authorization", "Bearer "+testAPIKey)
	badRequest.Header.Set("Content-Type", "application/json")
	badResponse := httptest.NewRecorder()
	NewHandler(invalid, testLogger(), testOptions()).ServeHTTP(badResponse, badRequest)
	if badResponse.Code != http.StatusBadRequest || invalid.createCalls != 0 {
		t.Errorf("POST /v1/persons with unknown field = %d and %d store calls, want 400 and zero", badResponse.Code, invalid.createCalls)
	}
}

func TestHandler_createPersonReturnsCommittedJobWhenFollowUpReadFails(t *testing.T) {
	personID, jobID := uuid.New(), uuid.New()
	displayName := "Octo Cat"
	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	updatedAt := createdAt.Add(time.Second)
	s := &testStore{
		createdPerson: store.Person{ID: personID, DisplayName: &displayName, CreatedAt: createdAt},
		createdJob: store.CollectionJob{
			ID: jobID, PersonID: personID, SourceKey: store.SourceGitHubHistory,
			Status: "queued", MaxAttempts: 10, CreatedAt: createdAt, UpdatedAt: updatedAt,
		},
		jobErr: errors.New("follow-up job read failed"),
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/persons", strings.NewReader(
		`{"login":"octocat","display_name":"Octo Cat"}`))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)

	if res.Code != http.StatusCreated {
		t.Fatalf("POST /v1/persons status = %d, want %d: %s", res.Code, http.StatusCreated, res.Body.String())
	}
	if got, want := res.Header().Get("Location"), "/v1/jobs/"+jobID.String(); got != want {
		t.Errorf("POST /v1/persons Location = %q, want %q", got, want)
	}
	wantBody := `{"data":{"person":{"id":"` + personID.String() + `","display_name":"Octo Cat","created_at":"2026-01-02T03:04:05Z","sources":[]},"job":{"id":"` + jobID.String() + `","person_id":"` + personID.String() + `","source":"github_history","status":"queued","attempts":0,"max_attempts":10,"created_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:06Z"}}}` + "\n"
	if got := res.Body.String(); got != wantBody {
		t.Errorf("POST /v1/persons body = %q, want %q", got, wantBody)
	}
	if s.jobCalls != 0 {
		t.Errorf("POST /v1/persons follow-up job reads = %d, want 0", s.jobCalls)
	}
}

func TestHandler_createPersonRejectsInvalidBodies(t *testing.T) {
	for _, tt := range []struct {
		name        string
		contentType string
		body        string
		wantStatus  int
	}{
		{name: "trailing JSON", contentType: "application/json", body: `{"login":"octocat"} {}`, wantStatus: http.StatusBadRequest},
		{name: "wrong media type", contentType: "text/plain", body: `{"login":"octocat"}`, wantStatus: http.StatusUnsupportedMediaType},
		{name: "oversized", contentType: "application/json", body: strings.Repeat(" ", maxRequestBody+1), wantStatus: http.StatusRequestEntityTooLarge},
		{name: "NUL display name", contentType: "application/json", body: `{"login":"octocat","display_name":"\u0000"}`, wantStatus: http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &testStore{}
			req := httptest.NewRequest(http.MethodPost, "/v1/persons", strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Content-Type", tt.contentType)
			res := httptest.NewRecorder()
			NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus || s.createCalls != 0 {
				t.Errorf("POST /v1/persons status/calls = %d/%d, want %d/0", res.Code, s.createCalls, tt.wantStatus)
			}
		})
	}
}

func TestHandler_patchPersonMapsPendingResolutionToConflict(t *testing.T) {
	personID := uuid.New()
	req := httptest.NewRequest(http.MethodPatch, "/v1/persons/"+personID.String(),
		strings.NewReader(`{"remove":[{"kind":"login","value":"octocat"}]}`))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	s := &testStore{identifiersErr: store.ErrOnboardingResolutionPending}
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusConflict {
		t.Fatalf("PATCH /v1/persons status = %d, want %d: %s", res.Code, http.StatusConflict, res.Body.String())
	}
	var response struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode PATCH error response: %v", err)
	}
	if response.Error.Message != "account resolution is still pending" {
		t.Errorf("PATCH error message = %q, want safe pending-resolution explanation", response.Error.Message)
	}
}

func TestHandler_activityReturnsNotFoundForUnknownPerson(t *testing.T) {
	s := &testStore{apiPersonErr: store.ErrNotFound}
	path := "/v1/persons/" + uuid.NewString() + "/activity?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z"
	res := serve(t, NewHandler(s, testLogger(), testOptions()), path)
	if res.Code != http.StatusNotFound || s.calls != 0 {
		t.Errorf("GET %s status/store calls = %d/%d, want 404/0", path, res.Code, s.calls)
	}
}

func TestHandler_rejectsMalformedQueryEncoding(t *testing.T) {
	for _, query := range []string{"limit=%zz", "q=%00"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/persons", nil)
		req.URL.RawQuery = query
		req.Header.Set("Authorization", "Bearer "+testAPIKey)
		res := httptest.NewRecorder()
		NewHandler(&testStore{}, testLogger(), testOptions()).ServeHTTP(res, req)
		if res.Code != http.StatusBadRequest {
			t.Errorf("GET /v1/persons with query %q status = %d, want 400", query, res.Code)
		}
	}
}

func TestHandler_syncPersonRejectsChunkedBody(t *testing.T) {
	s := &testStore{}
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+uuid.NewString()+"/sync", strings.NewReader("unexpected"))
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Idempotency-Key", "sync-request-1")
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusBadRequest || s.queuedKey != "" {
		t.Errorf("POST /sync with unknown-length body = %d and key %q, want 400 and no enqueue", res.Code, s.queuedKey)
	}
}

func TestHandler_syncPersonRequiresOneIdempotencyKey(t *testing.T) {
	s := &testStore{}
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+uuid.NewString()+"/sync", nil)
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Add("Idempotency-Key", "first")
	req.Header.Add("Idempotency-Key", "second")
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusBadRequest || s.queuedKey != "" {
		t.Errorf("POST /sync with duplicate idempotency keys = %d and %q, want 400 and no enqueue", res.Code, s.queuedKey)
	}
}

func TestHandler_syncPersonQueuesJob(t *testing.T) {
	s := &testStore{forge: store.ForgeInstance{ID: uuid.New()}}
	personID := uuid.New()
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+personID.String()+"/sync", nil)
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Idempotency-Key", "sync-request-1")
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusAccepted || s.queuedKey != "sync-request-1" {
		t.Fatalf("POST /sync status/key = %d/%q, want 202/sync-request-1: %s", res.Code, s.queuedKey, res.Body.String())
	}
	if !strings.HasPrefix(res.Header().Get("Location"), "/v1/jobs/") {
		t.Errorf("POST /sync Location = %q, want job URL", res.Header().Get("Location"))
	}
	if got := res.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("POST /sync Content-Type = %q, want application/json", got)
	}
}

func TestHandler_syncPersonMapsUnavailableOnboardingTargetToConflict(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+uuid.NewString()+"/sync", nil)
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Idempotency-Key", "sync-request-no-target")
	s := &testStore{forge: store.ForgeInstance{ID: uuid.New()}, enqueueErr: store.ErrOnboardingTargetUnavailable}
	res := httptest.NewRecorder()
	NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusConflict {
		t.Fatalf("POST /sync status = %d, want %d: %s", res.Code, http.StatusConflict, res.Body.String())
	}
	var response struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode POST /sync error response: %v", err)
	}
	if response.Error.Message != "account resolution target is unavailable" {
		t.Errorf("POST /sync error message = %q, want safe target-unavailable explanation", response.Error.Message)
	}
}

func TestHandler_syncPersonMapsEnqueueConflicts(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		message string
	}{
		{name: "idempotency mismatch", err: store.ErrIdempotencyConflict, message: "idempotency key is already assigned to another job"},
		{name: "active work", err: store.ErrCollectionJobActive, message: "collection work is already active"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+uuid.NewString()+"/sync", nil)
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Idempotency-Key", "sync-request-conflict")
			s := &testStore{forge: store.ForgeInstance{ID: uuid.New()}, enqueueErr: tt.err}
			res := httptest.NewRecorder()
			NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != http.StatusConflict {
				t.Fatalf("POST /sync status = %d, want %d: %s", res.Code, http.StatusConflict, res.Body.String())
			}
			var response struct {
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode POST /sync error response: %v", err)
			}
			if response.Error.Message != tt.message {
				t.Errorf("POST /sync error message = %q, want %q", response.Error.Message, tt.message)
			}
		})
	}
}

func TestDecodePageCursor_bindsAndAuthenticates(t *testing.T) {
	cursor := pageCursor{Kind: "persons", Filter: "octo", ID: uuid.New()}
	token, err := encodePageCursor(testAPIKey, cursor)
	if err != nil {
		t.Fatalf("encodePageCursor: %v", err)
	}
	decoded, err := decodePageCursor(testAPIKey, token, "persons", "octo")
	if err != nil || decoded.ID != cursor.ID {
		t.Fatalf("decodePageCursor = %+v, %v; want cursor ID %s", decoded, err, cursor.ID)
	}
	for _, test := range []struct {
		name   string
		secret string
		kind   string
		filter string
	}{
		{name: "wrong secret", secret: "another secret", kind: "persons", filter: "octo"},
		{name: "wrong filter", secret: testAPIKey, kind: "persons", filter: "other"},
		{name: "wrong endpoint", secret: testAPIKey, kind: "activity", filter: "octo"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := decodePageCursor(test.secret, token, test.kind, test.filter); err == nil {
				t.Error("decodePageCursor error = nil, want rejection")
			}
		})
	}
}

func TestHandler_removedSnapshotRoute(t *testing.T) {
	s := &testStore{}
	res := serve(t, NewHandler(s, testLogger(), testOptions()), "/github/users/octocat/repositories")
	if res.Code != http.StatusNotFound || s.calls != 0 {
		t.Errorf("legacy snapshot route status/calls = %d/%d, want 404/0", res.Code, s.calls)
	}
}

func TestHandler_methodNotAllowed(t *testing.T) {
	tests := []struct {
		name      string
		method    string
		path      string
		wantAllow string
	}{
		{name: "person collection", method: http.MethodDelete, path: "/v1/persons", wantAllow: "GET, POST"},
		{name: "person", method: http.MethodDelete, path: "/v1/persons/" + uuid.NewString(), wantAllow: "GET, PATCH"},
		{name: "sync", method: http.MethodGet, path: "/v1/persons/" + uuid.NewString() + "/sync", wantAllow: "POST"},
		{name: "job", method: http.MethodPost, path: "/v1/jobs/" + uuid.NewString(), wantAllow: "GET"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			res := httptest.NewRecorder()
			NewHandler(&testStore{}, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s %s status = %d, want %d: %s", tt.method, tt.path, res.Code, http.StatusMethodNotAllowed, res.Body.String())
			}
			if got := res.Header().Get("Allow"); got != tt.wantAllow {
				t.Errorf("%s %s Allow = %q, want %q", tt.method, tt.path, got, tt.wantAllow)
			}
		})
	}
}

func TestHandler_optionsMethodNotAllowed(t *testing.T) {
	req := httptest.NewRequest(http.MethodOptions, "/v1/persons", nil)
	res := httptest.NewRecorder()
	NewHandler(&testStore{}, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusMethodNotAllowed {
		t.Errorf("OPTIONS /v1/persons status = %d, want %d: %s", res.Code, http.StatusMethodNotAllowed, res.Body.String())
	}
	if got := res.Header().Get("Allow"); got != "GET, POST" {
		t.Errorf("OPTIONS /v1/persons Allow = %q, want %q", got, "GET, POST")
	}
}

func TestHandler_coverageAndCounts(t *testing.T) {
	personID, forgeID := uuid.New(), uuid.New()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	path := "/v1/persons/" + personID.String()
	tests := []struct {
		name string
		path string
		data *testStore
		want string
	}{
		{
			name: "coverage",
			path: path + "/coverage?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
			data: &testStore{coverage: []store.CoverageInterval{{
				ForgeInstanceID: forgeID, SourceKey: "github_history", StartsAt: from,
				EndsAt: to, Status: "complete", CoverageScope: "known public repositories",
				RecordedAt: from,
			}}},
			want: `{"data":[{"forge_instance_id":"` + forgeID.String() + `","source":"github_history","from":"2026-01-01T00:00:00Z","to":"2026-02-01T00:00:00Z","status":"complete","scope":"known public repositories","recorded_at":"2026-01-01T00:00:00Z"}]}` + "\n",
		},
		{
			name: "aggregate counts",
			path: path + "/counts?from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
			data: &testStore{counts: []store.ContributionCount{{
				ForgeInstanceID: forgeID, ActivityDate: from, Metric: "daily_total",
				Value: 7, ObservedAt: from,
			}}},
			want: `{"data":[{"forge_instance_id":"` + forgeID.String() + `","date":"2026-01-01T00:00:00Z","metric":"daily_total","value":7,"observed_at":"2026-01-01T00:00:00Z"}]}` + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := serve(t, NewHandler(tt.data, testLogger(), testOptions()), tt.path)
			if res.Code != http.StatusOK || res.Body.String() != tt.want {
				t.Errorf("GET %s = %d %q, want 200 %q", tt.path, res.Code, res.Body.String(), tt.want)
			}
			if tt.data.calls != 1 || tt.data.person != personID {
				t.Errorf("coverage/count store calls = %d for %s, want one call for %s", tt.data.calls, tt.data.person, personID)
			}
		})
	}
}

func TestHandler_healthz(t *testing.T) {
	res := serve(t, NewHandler(&testStore{}, testLogger(), testOptions()), "/healthz")
	if res.Code != http.StatusNoContent {
		t.Errorf("GET /healthz status = %d, want %d", res.Code, http.StatusNoContent)
	}
}

func TestHandler_readyz(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"ready", nil, http.StatusNoContent},
		{"database unavailable", errors.New("connection refused"), http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := serve(t, NewHandler(&testStore{readyErr: tt.err}, testLogger(), testOptions()), "/readyz")
			if res.Code != tt.want {
				t.Errorf("GET /readyz status = %d, want %d", res.Code, tt.want)
			}
			if res.Body.Len() != 0 {
				t.Errorf("GET /readyz body = %q, want empty", res.Body.String())
			}
		})
	}
}

func TestHandler_healthzIgnoresDatabaseOutage(t *testing.T) {
	res := serve(t, NewHandler(&testStore{readyErr: errors.New("down")}, testLogger(), testOptions()), "/healthz")
	if res.Code != http.StatusNoContent {
		t.Errorf("GET /healthz status = %d, want %d during database outage", res.Code, http.StatusNoContent)
	}
}

func TestHealthHandler(t *testing.T) {
	handler := NewHealthHandler(func(context.Context) error { return errors.New("down") }, testLogger())
	if res := serve(t, handler, "/healthz"); res.Code != http.StatusNoContent {
		t.Errorf("GET /healthz status = %d, want %d", res.Code, http.StatusNoContent)
	}
	if res := serve(t, handler, "/readyz"); res.Code != http.StatusServiceUnavailable {
		t.Errorf("GET /readyz status = %d, want %d", res.Code, http.StatusServiceUnavailable)
	}
}

func TestHandler_apiAuthentication(t *testing.T) {
	tests := []struct {
		name          string
		authorization string
		origin        string
		method        string
		wantStatus    int
		wantAllow     string
	}{
		{name: "missing token", method: http.MethodGet, wantStatus: http.StatusUnauthorized},
		{name: "invalid token", authorization: "Bearer invalid", method: http.MethodGet, wantStatus: http.StatusUnauthorized},
		{name: "wrong scheme", authorization: "Basic " + testAPIKey, method: http.MethodGet, wantStatus: http.StatusUnauthorized},
		{name: "wrong origin", authorization: "Bearer " + testAPIKey, origin: "https://evil.example", method: http.MethodGet, wantStatus: http.StatusForbidden},
		{name: "allowed origin", authorization: "Bearer " + testAPIKey, origin: "https://frontend.example", method: http.MethodGet, wantStatus: http.StatusNotFound, wantAllow: "https://frontend.example"},
		{name: "allowed preflight", origin: "https://frontend.example", method: http.MethodOptions, wantStatus: http.StatusNoContent, wantAllow: "https://frontend.example"},
		{name: "disallowed preflight header", origin: "https://frontend.example", method: http.MethodOptions, wantStatus: http.StatusForbidden, wantAllow: "https://frontend.example"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/v1/unknown", nil)
			if tt.authorization != "" {
				req.Header.Set("Authorization", tt.authorization)
			}
			if tt.origin != "" {
				req.Header.Set("Origin", tt.origin)
			}
			if tt.name == "allowed preflight" {
				req.Header.Set("Access-Control-Request-Method", "GET")
				req.Header.Set("Access-Control-Request-Headers", "authorization,content-type")
			}
			if tt.name == "disallowed preflight header" {
				req.Header.Set("Access-Control-Request-Method", "GET")
				req.Header.Set("Access-Control-Request-Headers", "x-secret")
			}
			res := httptest.NewRecorder()
			NewHandler(&testStore{}, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus {
				t.Errorf("%s /v1/unknown status = %d, want %d", tt.method, res.Code, tt.wantStatus)
			}
			if got := res.Header().Get("Access-Control-Allow-Origin"); got != tt.wantAllow {
				t.Errorf("Access-Control-Allow-Origin = %q, want %q", got, tt.wantAllow)
			}
			if tt.wantAllow != "" && res.Header().Get("Access-Control-Expose-Headers") != "Location, X-Request-ID" {
				t.Errorf("Access-Control-Expose-Headers = %q, want Location and request ID", res.Header().Get("Access-Control-Expose-Headers"))
			}
			if res.Header().Get("X-Request-ID") == "" {
				t.Error("response has no request ID")
			}
			if got := res.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store for private API routes", got)
			}
			if tt.wantStatus == http.StatusUnauthorized && res.Header().Get("WWW-Authenticate") == "" {
				t.Error("unauthorized response has no WWW-Authenticate header")
			}
		})
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/persons", nil)
	req.Header.Add("Authorization", "Bearer "+testAPIKey)
	req.Header.Add("Authorization", "Bearer "+testAPIKey)
	res := httptest.NewRecorder()
	NewHandler(&testStore{}, testLogger(), testOptions()).ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Errorf("GET /v1/persons with duplicate Authorization headers status = %d, want %d", res.Code, http.StatusUnauthorized)
	}
}

func TestRunServer_shutdownClosesBlockedHandler(t *testing.T) {
	started := make(chan struct{})
	contextDone := make(chan struct{})
	handlerDone := make(chan struct{})
	releaseHandler := make(chan struct{}, 1)
	defer close(releaseHandler)

	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(contextDone)
		<-releaseHandler
		close(handlerDone)
	}))
	t.Cleanup(ts.Close)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	serveReturned := make(chan struct{})
	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(ctx, ts.Config, 25*time.Millisecond, testLogger(), func() error {
			err := ts.Config.Serve(ts.Listener)
			close(serveReturned)
			return err
		})
	}()

	client := &http.Client{Timeout: 2 * time.Second}
	requestDone := make(chan error, 1)
	go func() {
		response, err := client.Get("http://" + ts.Listener.Addr().String())
		if err == nil {
			err = response.Body.Close()
		}
		requestDone <- err
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	cancel()

	select {
	case <-contextDone:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked handler was not interrupted by connection close")
	}
	select {
	case err := <-runDone:
		t.Fatalf("runServer returned before blocked handler completed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	releaseHandler <- struct{}{}
	select {
	case err := <-runDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("runServer shutdown error = %v, want context.DeadlineExceeded", err)
		}
		select {
		case <-handlerDone:
		default:
			t.Error("runServer returned before handler completion")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runServer did not finish after the handler completed")
	}
	select {
	case <-serveReturned:
	default:
		t.Error("runServer returned before the server goroutine")
	}
	select {
	case <-requestDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client request did not finish")
	}
}

func TestRunServer_serveErrorWaitsForHandler(t *testing.T) {
	started := make(chan struct{})
	releaseHandler := make(chan struct{})
	handlerDone := make(chan struct{})
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-releaseHandler
		close(handlerDone)
	}))
	t.Cleanup(ts.Close)

	runDone := make(chan error, 1)
	go func() {
		runDone <- runServer(t.Context(), ts.Config, time.Second, testLogger(), func() error {
			go ts.Config.Handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
			<-started
			return errors.New("serve failed")
		})
	}()

	select {
	case err := <-runDone:
		t.Fatalf("runServer returned before handler completed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseHandler)
	select {
	case err := <-runDone:
		if err == nil || err.Error() != "serve failed" {
			t.Errorf("runServer error = %v, want serve failed", err)
		}
		select {
		case <-handlerDone:
		default:
			t.Error("runServer returned before handler completion")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runServer did not finish after handler completed")
	}
}

func TestHandlerTracker_rejectsAfterShutdown(t *testing.T) {
	calls := 0
	tracker := &handlerTracker{handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		calls++
	})}
	tracker.stop()

	res := httptest.NewRecorder()
	tracker.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/", nil))
	if res.Code != http.StatusServiceUnavailable {
		t.Errorf("tracker.ServeHTTP status = %d, want %d", res.Code, http.StatusServiceUnavailable)
	}
	if calls != 0 {
		t.Errorf("handler calls = %d, want 0", calls)
	}
}

func serve(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if strings.HasPrefix(path, "/v1") {
		req.Header.Set("Authorization", "Bearer "+testAPIKey)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestHandler_createPersonSelectsForge(t *testing.T) {
	tests := []struct {
		name         string
		body         string
		wantStatus   int
		wantProvider string
	}{
		{"default is GitHub", `{"login":"octocat"}`, http.StatusCreated, "github"},
		{"GitLab", `{"forge":"gitlab.com","login":"jane.doe"}`, http.StatusCreated, "gitlab"},
		{"Codeberg", `{"forge":"codeberg.org","login":"jane_doe-1"}`, http.StatusCreated, "forgejo"},
		{"unknown forge", `{"forge":"git.example.com","login":"jane"}`, http.StatusBadRequest, ""},
		{"login invalid for GitHub", `{"forge":"github.com","login":"jane.doe"}`, http.StatusBadRequest, ""},
		{"consecutive GitHub hyphens", `{"forge":"github.com","login":"jane--doe"}`, http.StatusBadRequest, ""},
		{"login invalid for GitLab", `{"forge":"gitlab.com","login":"-jane"}`, http.StatusBadRequest, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &testStore{}
			req := httptest.NewRequest(http.MethodPost, "/v1/persons", strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Content-Type", "application/json")
			res := httptest.NewRecorder()
			NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d: %s", res.Code, tt.wantStatus, res.Body.String())
			}
			if tt.wantProvider != "" && s.lastForge.Provider != tt.wantProvider {
				t.Errorf("forge provider = %q, want %q", s.lastForge.Provider, tt.wantProvider)
			}
			if tt.wantProvider == "" && s.createCalls != 0 {
				t.Errorf("store create calls = %d, want zero for rejected request", s.createCalls)
			}
		})
	}
}

func TestHandler_patchPersonValidatesLoginsForSelectedForge(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"GitLab handle with dot", `{"forge":"gitlab.com","add":[{"kind":"login","value":"jane.doe"}]}`, http.StatusOK},
		{"GitLab handle on remove", `{"forge":"gitlab.com","remove":[{"kind":"login","value":"jane.doe"}]}`, http.StatusOK},
		{"same handle on GitHub", `{"add":[{"kind":"login","value":"jane.doe"}]}`, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPatch, "/v1/persons/"+uuid.NewString(), strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Content-Type", "application/json")
			res := httptest.NewRecorder()
			NewHandler(&testStore{}, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d: %s", res.Code, tt.wantStatus, res.Body.String())
			}
		})
	}
}

func TestHandler_listPersonsInclude(t *testing.T) {
	first, second := uuid.New(), uuid.New()
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	name := "Alex"
	source := `{"source":"github_history","status":"partial","gap_count":2,"recorded_at":"2026-01-02T03:04:05Z"}`
	alex := `{"id":"` + first.String() + `","display_name":"Alex","created_at":"2026-01-02T03:04:05Z"`
	other := `{"id":"` + second.String() + `","created_at":"2026-01-02T03:04:05Z"`
	tests := []struct {
		name       string
		query      string
		people     int
		err        error
		status     int
		data       string
		fieldCalls int
	}{
		{name: "default is unchanged", people: 2, status: http.StatusOK, data: alex + `},` + other + `}`},
		{name: "sources", query: "?include=sources", people: 2, status: http.StatusOK,
			data: alex + `,"sources":[` + source + `]},` + other + `,"sources":[]}`, fieldCalls: 1},
		{name: "project count", query: "?include=project_count", people: 2, status: http.StatusOK,
			data: alex + `,"project_count":3},` + other + `,"project_count":0}`, fieldCalls: 1},
		{name: "both", query: "?include=project_count,sources", people: 2, status: http.StatusOK,
			data: alex + `,"sources":[` + source + `],"project_count":3},` + other + `,"sources":[],"project_count":0}`, fieldCalls: 2},
		{name: "empty page", query: "?include=sources,project_count", status: http.StatusOK},
		{name: "unknown field", query: "?include=emails", people: 2, status: http.StatusBadRequest},
		{name: "empty value", query: "?include=", people: 2, status: http.StatusBadRequest},
		{name: "empty item", query: "?include=sources,", people: 2, status: http.StatusBadRequest},
		{name: "repeated item", query: "?include=sources,sources", people: 2, status: http.StatusBadRequest},
		{name: "repeated parameter", query: "?include=sources&include=project_count", people: 2, status: http.StatusBadRequest},
		{name: "store failure", query: "?include=sources", people: 2, err: errors.New("database failed"),
			status: http.StatusInternalServerError, fieldCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &testStore{
				err:           tt.err,
				people:        []store.APIPerson{{ID: first, DisplayName: &name, CreatedAt: created}, {ID: second, CreatedAt: created}}[:tt.people],
				sources:       map[uuid.UUID][]store.APISourceCoverage{first: {{Source: "github_history", Status: "partial", GapCount: 2, RecordedAt: created}}},
				projectCounts: map[uuid.UUID]int64{first: 3},
			}
			path := "/v1/persons" + tt.query
			res := serve(t, NewHandler(s, testLogger(), testOptions()), path)
			if res.Code != tt.status {
				t.Fatalf("GET %s status = %d, want %d: %s", path, res.Code, tt.status, res.Body)
			}
			if want := `{"data":[` + tt.data + `],"page":{"has_more":false}}` + "\n"; tt.status == http.StatusOK && res.Body.String() != want {
				t.Errorf("GET %s body = %s, want %s", path, res.Body, want)
			}
			if s.fieldCalls != tt.fieldCalls {
				t.Errorf("GET %s field queries = %d, want %d", path, s.fieldCalls, tt.fieldCalls)
			}
		})
	}
}

func TestHandler_createPersonRejectionLeavesNoState(t *testing.T) {
	tests := []struct {
		name            string
		body            string
		createErr       error
		wantStatus      int
		wantCreateCalls int
	}{
		{name: "invalid login", body: `{"login":"jane.doe"}`, wantStatus: http.StatusBadRequest},
		{name: "invalid email", body: `{"login":"octocat","emails":["not-an-email"]}`, wantStatus: http.StatusBadRequest},
		{name: "duplicate normalized email", body: `{"login":"octocat","emails":["dev@example.com","dev@EXAMPLE.COM"]}`, wantStatus: http.StatusBadRequest},
		{name: "unknown forge", body: `{"forge":"git.example.com","login":"octocat"}`, wantStatus: http.StatusBadRequest},
		{name: "identity conflict", body: `{"login":"octocat"}`, createErr: store.ErrIdentityConflict, wantStatus: http.StatusConflict, wantCreateCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &testStore{createErr: tt.createErr}
			req := httptest.NewRequest(http.MethodPost, "/v1/persons", strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Content-Type", "application/json")
			res := httptest.NewRecorder()
			NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus {
				t.Fatalf("POST /v1/persons status = %d, want %d: %s", res.Code, tt.wantStatus, res.Body.String())
			}
			if s.createCalls != tt.wantCreateCalls {
				t.Errorf("create calls = %d, want %d", s.createCalls, tt.wantCreateCalls)
			}
			if s.forgeWrites != 0 || s.createdPerson.ID != uuid.Nil || s.createdJob.ID != uuid.Nil {
				t.Errorf("rejected create persisted state: forge writes = %d, person = %s, job = %s; want none",
					s.forgeWrites, s.createdPerson.ID, s.createdJob.ID)
			}
		})
	}
}

func TestHandler_patchPersonRejectionLeavesNoState(t *testing.T) {
	tests := []struct {
		name            string
		body            string
		identifiersErr  error
		wantStatus      int
		wantUpdateCalls int
	}{
		{name: "invalid login", body: `{"add":[{"kind":"login","value":"jane.doe"}]}`, wantStatus: http.StatusBadRequest},
		{name: "same identifier added and removed", body: `{"add":[{"kind":"login","value":"octocat"}],"remove":[{"kind":"login","value":"octocat"}]}`, wantStatus: http.StatusBadRequest},
		{name: "identity conflict", body: `{"add":[{"kind":"login","value":"octocat"}]}`, identifiersErr: store.ErrIdentityConflict, wantStatus: http.StatusConflict, wantUpdateCalls: 1},
		{name: "missing person", body: `{"add":[{"kind":"login","value":"octocat"}]}`, identifiersErr: store.ErrNotFound, wantStatus: http.StatusNotFound, wantUpdateCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &testStore{identifiersErr: tt.identifiersErr}
			req := httptest.NewRequest(http.MethodPatch, "/v1/persons/"+uuid.NewString(), strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Content-Type", "application/json")
			res := httptest.NewRecorder()
			NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus {
				t.Fatalf("PATCH /v1/persons status = %d, want %d: %s", res.Code, tt.wantStatus, res.Body.String())
			}
			if s.updateCalls != tt.wantUpdateCalls {
				t.Errorf("update calls = %d, want %d", s.updateCalls, tt.wantUpdateCalls)
			}
			if s.forgeWrites != 0 {
				t.Errorf("forge writes = %d, want zero for rejected PATCH", s.forgeWrites)
			}
		})
	}
}

func TestHandler_syncPersonRejectionLeavesNoState(t *testing.T) {
	tests := []struct {
		name             string
		forge            store.ForgeInstance
		enqueueErr       error
		body             string
		wantStatus       int
		wantEnqueueCalls int
	}{
		{name: "known forge has no stored instance", wantStatus: http.StatusConflict},
		{name: "store rejection", forge: store.ForgeInstance{ID: uuid.New()}, enqueueErr: store.ErrOnboardingTargetUnavailable, wantStatus: http.StatusConflict, wantEnqueueCalls: 1},
		{name: "request body", forge: store.ForgeInstance{ID: uuid.New()}, body: "unexpected", wantStatus: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &testStore{forge: tt.forge, enqueueErr: tt.enqueueErr}
			req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+uuid.NewString()+"/sync", strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
			req.Header.Set("Idempotency-Key", "sync-request-1")
			res := httptest.NewRecorder()
			NewHandler(s, testLogger(), testOptions()).ServeHTTP(res, req)
			if res.Code != tt.wantStatus {
				t.Fatalf("POST /sync status = %d, want %d: %s", res.Code, tt.wantStatus, res.Body.String())
			}
			if s.enqueueCalls != tt.wantEnqueueCalls {
				t.Errorf("enqueue calls = %d, want %d", s.enqueueCalls, tt.wantEnqueueCalls)
			}
			if s.forgeWrites != 0 || s.createdJob.ID != uuid.Nil || s.queuedKey != "" {
				t.Errorf("rejected sync persisted state: forge writes = %d, job = %s, key = %q; want none",
					s.forgeWrites, s.createdJob.ID, s.queuedKey)
			}
		})
	}
}
