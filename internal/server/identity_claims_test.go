// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type identityClaimStore struct {
	testStore
	submissions []store.IdentityClaimSubmissionInput
	result      store.IdentityClaimResult
	err         error
	replayed    bool
}

func (s *identityClaimStore) ForgeForHost(_ context.Context, host string) (store.ForgeInstance, store.SourceProfile, error) {
	profile, ok := store.ProfileForHost(host)
	if !ok {
		return store.ForgeInstance{}, store.SourceProfile{}, store.ErrUnknownForge
	}
	if s.forge.ID == uuid.Nil {
		s.forge = store.ForgeInstance{ID: uuid.New()}
	}
	s.forge.Provider, s.forge.BaseURL = profile.Provider, profile.BaseURL
	return s.forge, profile, nil
}

func (s *identityClaimStore) ExecuteIdentityClaimSubmission(_ context.Context, input store.IdentityClaimSubmissionInput) (store.IdentityClaimResult, bool, error) {
	s.submissions = append(s.submissions, input)
	if s.err != nil {
		return store.IdentityClaimResult{}, false, s.err
	}
	if s.result.OperationID == uuid.Nil {
		s.result = store.IdentityClaimResult{
			OperationID: uuid.New(), ClaimID: uuid.New(), PersonID: input.Claim.PersonID,
			Disposition: input.Claim.Disposition, AssertedAt: time.Now().UTC(),
		}
		if input.Claim.Disposition == "accepted" {
			s.result.NormalizerVersion = 1000
		}
	}
	return s.result, s.replayed, nil
}

func serveIdentityClaim(t *testing.T, handler http.Handler, personID uuid.UUID, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+personID.String()+"/identity-claims", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func TestHandler_identityClaimSubmission(t *testing.T) {
	personID := uuid.New()
	s := &identityClaimStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	body := `{"kind":"login","value":"OctoCat","disposition":"proposed","evidence":{"source":"test"}}`
	res := serveIdentityClaim(t, handler, personID, body, "claim-1")
	if res.Code != http.StatusCreated {
		t.Fatalf("POST identity claim = %d %s, want 201", res.Code, res.Body)
	}
	var response struct {
		Data store.IdentityClaimResult `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Data.OperationID == uuid.Nil || response.Data.ClaimID == uuid.Nil || response.Data.PersonID != personID || response.Data.Disposition != "proposed" {
		t.Errorf("response = %+v, want safe claim result", response.Data)
	}
	for _, private := range []string{"OctoCat", "octocat", "evidence"} {
		if strings.Contains(res.Body.String(), private) {
			t.Errorf("response contains %q: %s", private, res.Body)
		}
	}
	if len(s.submissions) != 1 {
		t.Fatalf("submissions = %d, want 1", len(s.submissions))
	}
	submission := s.submissions[0]
	if submission.Claim.IdentityKey.Normalized != "octocat" || submission.Claim.IdentityKey.Value != "OctoCat" ||
		submission.Operation.PersonID != personID || submission.Operation.RequestID == "" {
		t.Errorf("submission = %+v, want normalized key and request metadata", submission)
	}
	if submission.Operation.Kind != store.IdentityOperationClaim || len(submission.Operation.Request) != 0 {
		t.Errorf("operation = %+v, want claim kind with store-derived request fingerprint", submission.Operation)
	}

	s.replayed = true
	replay := serveIdentityClaim(t, handler, personID, body, "claim-1")
	if replay.Code != http.StatusOK {
		t.Errorf("replay status = %d, want 200", replay.Code)
	}
}

func TestHandler_identityClaimSubmissionAccepted(t *testing.T) {
	personID := uuid.New()
	s := &identityClaimStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	body := `{"kind":"login","value":"octocat","disposition":"accepted","reviewed_by":"reviewer"}`
	res := serveIdentityClaim(t, handler, personID, body, "accepted-1")
	if res.Code != http.StatusCreated {
		t.Fatalf("POST accepted identity claim = %d %s, want 201", res.Code, res.Body)
	}
	var response struct {
		Data store.IdentityClaimResult `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode accepted response: %v", err)
	}
	if response.Data.Disposition != "accepted" || response.Data.NormalizerVersion != 1000 {
		t.Errorf("accepted response = %+v, want accepted generation metadata", response.Data)
	}
	if len(s.submissions) != 1 || s.submissions[0].Claim.Method != "manual" || s.submissions[0].Claim.ReviewedBy != "reviewer" {
		t.Errorf("accepted submission = %+v, want manual review metadata", s.submissions)
	}
}

func TestHandler_identityClaimSubmissionRejectsInvalidRequests(t *testing.T) {
	personID := uuid.New()
	tests := []struct {
		name       string
		body       string
		key        string
		personErr  error
		storeErr   error
		wantStatus int
	}{
		{name: "missing key", body: `{"kind":"login","value":"octocat"}`, wantStatus: http.StatusBadRequest},
		{name: "invalid JSON", body: `{`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "unknown field", body: `{"kind":"login","value":"octocat","extra":true}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "invalid kind", body: `{"kind":"name","value":"Octo Cat"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "accepted without reviewer", body: `{"kind":"login","value":"octocat","disposition":"accepted"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "reviewer on proposed claim", body: `{"kind":"login","value":"octocat","disposition":"proposed","reviewed_by":"reviewer"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "email with forge", body: `{"kind":"email","value":"writer@example.com","forge":"github.com"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "invalid email", body: `{"kind":"email","value":"not-an-email"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "invalid login", body: `{"kind":"login","value":"bad login"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "unknown forge", body: `{"kind":"login","value":"octocat","forge":"unknown.example"}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "missing person", body: `{"kind":"login","value":"octocat"}`, key: "key", personErr: store.ErrNotFound, wantStatus: http.StatusNotFound},
		{name: "store not found", body: `{"kind":"login","value":"octocat"}`, key: "key", storeErr: store.ErrNotFound, wantStatus: http.StatusNotFound},
		{name: "identity conflict", body: `{"kind":"login","value":"octocat"}`, key: "key", storeErr: store.ErrIdentityConflict, wantStatus: http.StatusConflict},
		{name: "idempotency conflict", body: `{"kind":"login","value":"octocat"}`, key: "key", storeErr: store.ErrIdempotencyConflict, wantStatus: http.StatusConflict},
		{name: "internal error", body: `{"kind":"login","value":"octocat"}`, key: "key", storeErr: errors.New("database failed"), wantStatus: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &identityClaimStore{err: tt.storeErr}
			s.apiPersonErr = tt.personErr
			handler := NewHandler(s, testLogger(), testOptions())
			res := serveIdentityClaim(t, handler, personID, tt.body, tt.key)
			if res.Code != tt.wantStatus {
				t.Errorf("POST identity claim = %d %s, want %d", res.Code, res.Body, tt.wantStatus)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("response exposes internal error: %s", res.Body)
			}
		})
	}
}

func TestHandler_identityClaimSubmissionRequiresAuthentication(t *testing.T) {
	s := &identityClaimStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+uuid.NewString()+"/identity-claims", strings.NewReader(`{"kind":"login","value":"octocat"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated status = %d, want 401", res.Code)
	}
}

func TestHandler_identityClaimRouteAllowsOnlyPost(t *testing.T) {
	s := &identityClaimStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	req := httptest.NewRequest(http.MethodGet, "/v1/persons/"+uuid.NewString()+"/identity-claims", nil)
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusMethodNotAllowed || res.Header().Get("Allow") != "POST" {
		t.Errorf("GET identity claims = %d, Allow %q; want 405 and POST", res.Code, res.Header().Get("Allow"))
	}
}
