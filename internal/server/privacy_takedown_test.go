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

type privacyTakedownStore struct {
	identityMergeStore
	takedownInput  store.PrivacyTakedownInput
	takedownResult store.PrivacyTakedownResult
	takedownErr    error
	takedownReplay bool
}

func (s *privacyTakedownStore) ExecutePrivacyTakedown(_ context.Context, input store.PrivacyTakedownInput) (store.PrivacyTakedownResult, bool, error) {
	s.takedownInput = input
	if s.takedownErr != nil {
		return store.PrivacyTakedownResult{}, false, s.takedownErr
	}
	if s.takedownResult.OperationID == uuid.Nil {
		s.takedownResult = store.PrivacyTakedownResult{
			OperationID: uuid.New(), PersonID: input.PersonID, TakedownAt: time.Now().UTC(),
			DeletionState: "takedown_pending", LegalHoldUntil: input.LegalHoldUntil,
		}
	}
	return s.takedownResult, s.takedownReplay, nil
}

func servePrivacyTakedown(t *testing.T, handler http.Handler, personID uuid.UUID, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+personID.String()+"/takedown", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func TestHandler_privacyTakedown(t *testing.T) {
	personID := uuid.New()
	s := &privacyTakedownStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	legalHold := time.Now().Add(72 * time.Hour).UTC().Format(time.RFC3339)
	body := `{"reason":"requested removal","legal_hold_until":"` + legalHold + `","retention_policy":{"raw_days":10}}`
	res := servePrivacyTakedown(t, handler, personID, body, "takedown-1")
	if res.Code != http.StatusCreated {
		t.Fatalf("POST takedown = %d %s, want 201", res.Code, res.Body)
	}
	var response struct {
		Data store.PrivacyTakedownResult `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode takedown response: %v", err)
	}
	if response.Data.OperationID == uuid.Nil || response.Data.PersonID != personID ||
		response.Data.TakedownAt.IsZero() || response.Data.DeletionState != "takedown_pending" ||
		response.Data.LegalHoldUntil == nil {
		t.Errorf("takedown response = %+v, want pending state and legal hold", response.Data)
	}
	for _, private := range []string{"requested removal", "retention_policy", "raw_days"} {
		if strings.Contains(res.Body.String(), private) {
			t.Errorf("takedown response contains %q: %s", private, res.Body)
		}
	}
	if s.takedownInput.PersonID != personID || s.takedownInput.Reason != "requested removal" ||
		s.takedownInput.LegalHoldUntil == nil || s.takedownInput.RetentionPolicy == nil ||
		s.takedownInput.RetentionPolicy.RawDays != 10 || s.takedownInput.Operation.Kind != store.IdentityOperationTakedown ||
		s.takedownInput.Operation.RequestID == "" {
		t.Errorf("takedown input = %+v, want reason, policy and operation metadata", s.takedownInput)
	}
	s.takedownReplay = true
	replay := servePrivacyTakedown(t, handler, personID, body, "takedown-1")
	if replay.Code != http.StatusOK {
		t.Errorf("takedown replay status = %d, want 200", replay.Code)
	}
}

func TestHandler_privacyTakedownRejectsInvalidRequests(t *testing.T) {
	personID := uuid.New()
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	tests := []struct {
		name      string
		body      string
		key       string
		personErr error
		storeErr  error
		want      int
	}{
		{name: "missing key", body: `{"reason":"requested removal"}`, want: http.StatusBadRequest},
		{name: "invalid JSON", body: `{`, key: "key", want: http.StatusBadRequest},
		{name: "missing reason", body: `{}`, key: "key", want: http.StatusBadRequest},
		{name: "reason too long", body: `{"reason":"` + strings.Repeat("x", 501) + `"}`, key: "key", want: http.StatusBadRequest},
		{name: "past legal hold", body: `{"reason":"requested removal","legal_hold_until":"` + past + `"}`, key: "key", want: http.StatusBadRequest},
		{name: "negative retention", body: `{"reason":"requested removal","retention_policy":{"raw_days":-1}}`, key: "key", want: http.StatusBadRequest},
		{name: "missing person", body: `{"reason":"requested removal"}`, key: "key", personErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "store not found", body: `{"reason":"requested removal"}`, key: "key", storeErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "privacy conflict", body: `{"reason":"requested removal"}`, key: "key", storeErr: store.ErrIdentityConflict, want: http.StatusConflict},
		{name: "idempotency conflict", body: `{"reason":"requested removal"}`, key: "key", storeErr: store.ErrIdempotencyConflict, want: http.StatusConflict},
		{name: "internal error", body: `{"reason":"requested removal"}`, key: "key", storeErr: errors.New("database failed"), want: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &privacyTakedownStore{takedownErr: tt.storeErr}
			s.apiPersonErr = tt.personErr
			handler := NewHandler(s, testLogger(), testOptions())
			res := servePrivacyTakedown(t, handler, personID, tt.body, tt.key)
			if res.Code != tt.want {
				t.Errorf("POST takedown = %d %s, want %d", res.Code, res.Body, tt.want)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("response exposes internal error: %s", res.Body)
			}
		})
	}
}

func TestHandler_privacyTakedownRequiresAuthenticationAndPost(t *testing.T) {
	s := &privacyTakedownStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	path := "/v1/persons/" + uuid.NewString() + "/takedown"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"reason":"requested removal"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated takedown status = %d, want 401", res.Code)
	}
	get := httptest.NewRequest(http.MethodGet, path, nil)
	get.Header.Set("Authorization", "Bearer "+testAPIKey)
	getRes := httptest.NewRecorder()
	handler.ServeHTTP(getRes, get)
	if getRes.Code != http.StatusMethodNotAllowed || getRes.Header().Get("Allow") != "POST" {
		t.Errorf("GET takedown = %d, Allow %q; want 405 and POST", getRes.Code, getRes.Header().Get("Allow"))
	}
}
