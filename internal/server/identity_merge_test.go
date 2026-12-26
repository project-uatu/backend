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

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type identityMergeStore struct {
	identitySplitStore
	mergeInput  store.IdentityMergeInput
	mergeResult store.IdentityMergeResult
	mergeErr    error
	mergeReplay bool
}

func (s *identityMergeStore) ExecuteIdentityMerge(_ context.Context, input store.IdentityMergeInput) (store.IdentityMergeResult, bool, error) {
	s.mergeInput = input
	if s.mergeErr != nil {
		return store.IdentityMergeResult{}, false, s.mergeErr
	}
	if s.mergeResult.OperationID == uuid.Nil {
		s.mergeResult = store.IdentityMergeResult{
			OperationID: uuid.New(), SourcePersonID: input.PersonID, TargetPersonID: input.TargetPersonID,
			ClaimIDs: []uuid.UUID{uuid.New()}, NormalizerVersion: 1000,
			CollectionJobIDs: []uuid.UUID{uuid.New(), uuid.New()},
		}
	}
	return s.mergeResult, s.mergeReplay, nil
}

func serveIdentityMerge(t *testing.T, handler http.Handler, personID uuid.UUID, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+personID.String()+"/merge", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func TestHandler_identityMerge(t *testing.T) {
	personID, targetID := uuid.New(), uuid.New()
	s := &identityMergeStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	body := `{"target_person_id":"` + targetID.String() + `"}`
	res := serveIdentityMerge(t, handler, personID, body, "merge-1")
	if res.Code != http.StatusCreated {
		t.Fatalf("POST merge = %d %s, want 201", res.Code, res.Body)
	}
	var response struct {
		Data store.IdentityMergeResult `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode merge response: %v", err)
	}
	if response.Data.OperationID == uuid.Nil || response.Data.SourcePersonID != personID ||
		response.Data.TargetPersonID != targetID || len(response.Data.ClaimIDs) != 1 ||
		response.Data.NormalizerVersion != 1000 || len(response.Data.CollectionJobIDs) != 2 {
		t.Errorf("merge response = %+v, want merge and collection metadata", response.Data)
	}
	if s.mergeInput.PersonID != personID || s.mergeInput.TargetPersonID != targetID ||
		s.mergeInput.Operation.Kind != store.IdentityOperationMerge || s.mergeInput.Operation.RequestID == "" {
		t.Errorf("merge input = %+v, want source, target and operation metadata", s.mergeInput)
	}
	s.mergeReplay = true
	replay := serveIdentityMerge(t, handler, personID, body, "merge-1")
	if replay.Code != http.StatusOK {
		t.Errorf("merge replay status = %d, want 200", replay.Code)
	}
}

func TestHandler_identityMergeRejectsInvalidRequests(t *testing.T) {
	personID, targetID := uuid.New(), uuid.New()
	tests := []struct {
		name      string
		body      string
		key       string
		personErr error
		storeErr  error
		want      int
	}{
		{name: "missing key", body: `{"target_person_id":"` + targetID.String() + `"}`, want: http.StatusBadRequest},
		{name: "invalid JSON", body: `{`, key: "key", want: http.StatusBadRequest},
		{name: "missing target", body: `{}`, key: "key", want: http.StatusBadRequest},
		{name: "zero target", body: `{"target_person_id":"00000000-0000-0000-0000-000000000000"}`, key: "key", want: http.StatusBadRequest},
		{name: "source is target", body: `{"target_person_id":"` + personID.String() + `"}`, key: "key", want: http.StatusBadRequest},
		{name: "missing person", body: `{"target_person_id":"` + targetID.String() + `"}`, key: "key", personErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "store not found", body: `{"target_person_id":"` + targetID.String() + `"}`, key: "key", storeErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "identity conflict", body: `{"target_person_id":"` + targetID.String() + `"}`, key: "key", storeErr: store.ErrIdentityConflict, want: http.StatusConflict},
		{name: "idempotency conflict", body: `{"target_person_id":"` + targetID.String() + `"}`, key: "key", storeErr: store.ErrIdempotencyConflict, want: http.StatusConflict},
		{name: "internal error", body: `{"target_person_id":"` + targetID.String() + `"}`, key: "key", storeErr: errors.New("database failed"), want: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &identityMergeStore{mergeErr: tt.storeErr}
			s.apiPersonErr = tt.personErr
			handler := NewHandler(s, testLogger(), testOptions())
			res := serveIdentityMerge(t, handler, personID, tt.body, tt.key)
			if res.Code != tt.want {
				t.Errorf("POST merge = %d %s, want %d", res.Code, res.Body, tt.want)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("response exposes internal error: %s", res.Body)
			}
		})
	}
}

func TestHandler_identityMergeRequiresAuthenticationAndPost(t *testing.T) {
	s := &identityMergeStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	path := "/v1/persons/" + uuid.NewString() + "/merge"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"target_person_id":"`+uuid.NewString()+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated merge status = %d, want 401", res.Code)
	}
	get := httptest.NewRequest(http.MethodGet, path, nil)
	get.Header.Set("Authorization", "Bearer "+testAPIKey)
	getRes := httptest.NewRecorder()
	handler.ServeHTTP(getRes, get)
	if getRes.Code != http.StatusMethodNotAllowed || getRes.Header().Get("Allow") != "POST" {
		t.Errorf("GET merge = %d, Allow %q; want 405 and POST", getRes.Code, getRes.Header().Get("Allow"))
	}
}
