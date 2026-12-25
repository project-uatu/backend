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

type identityRenameStore struct {
	identityClaimStore
	renameInput  store.IdentityRenameInput
	renameResult store.IdentityRenameResult
	renameErr    error
	renameReplay bool
}

func (s *identityRenameStore) ExecuteIdentityRename(_ context.Context, input store.IdentityRenameInput) (store.IdentityRenameResult, bool, error) {
	s.renameInput = input
	if s.renameErr != nil {
		return store.IdentityRenameResult{}, false, s.renameErr
	}
	if s.renameResult.OperationID == uuid.Nil {
		oldClaim, aliasClaim, newClaim := uuid.New(), uuid.New(), uuid.New()
		s.renameResult = store.IdentityRenameResult{
			OperationID: uuid.New(), PersonID: input.PersonID, OldClaimID: &oldClaim,
			AliasClaimID: &aliasClaim, NewClaimID: newClaim, NormalizerVersion: 1000,
		}
	}
	return s.renameResult, s.renameReplay, nil
}

func serveIdentityRename(t *testing.T, handler http.Handler, personID uuid.UUID, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+personID.String()+"/rename", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func TestHandler_identityRename(t *testing.T) {
	personID := uuid.New()
	s := &identityRenameStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	res := serveIdentityRename(t, handler, personID, `{"account_id":"42","login":"new-login"}`, "rename-1")
	if res.Code != http.StatusCreated {
		t.Fatalf("POST rename = %d %s, want 201", res.Code, res.Body)
	}
	var response struct {
		Data store.IdentityRenameResult `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode rename response: %v", err)
	}
	if response.Data.OperationID == uuid.Nil || response.Data.PersonID != personID ||
		response.Data.OldClaimID == nil || response.Data.AliasClaimID == nil ||
		response.Data.NewClaimID == uuid.Nil || response.Data.NormalizerVersion != 1000 {
		t.Errorf("rename response = %+v, want safe rename metadata", response.Data)
	}
	for _, private := range []string{"new-login", "account_id", `\"42\"`} {
		if strings.Contains(res.Body.String(), private) {
			t.Errorf("rename response contains %q: %s", private, res.Body)
		}
	}
	if s.renameInput.PersonID != personID || s.renameInput.ForgeInstanceID == uuid.Nil ||
		s.renameInput.AccountID != "42" || s.renameInput.NewLogin != "new-login" ||
		s.renameInput.Operation.Kind != store.IdentityOperationRename || s.renameInput.Operation.RequestID == "" {
		t.Errorf("rename input = %+v, want account, forge and operation metadata", s.renameInput)
	}
	s.renameReplay = true
	replay := serveIdentityRename(t, handler, personID, `{"account_id":"42","login":"new-login"}`, "rename-1")
	if replay.Code != http.StatusOK {
		t.Errorf("rename replay status = %d, want 200", replay.Code)
	}
}

func TestHandler_identityRenameRejectsInvalidRequests(t *testing.T) {
	personID := uuid.New()
	tests := []struct {
		name      string
		body      string
		key       string
		personErr error
		storeErr  error
		want      int
	}{
		{name: "missing key", body: `{"account_id":"42","login":"new-login"}`, want: http.StatusBadRequest},
		{name: "invalid JSON", body: `{`, key: "key", want: http.StatusBadRequest},
		{name: "missing account", body: `{"login":"new-login"}`, key: "key", want: http.StatusBadRequest},
		{name: "missing login", body: `{"account_id":"42"}`, key: "key", want: http.StatusBadRequest},
		{name: "invalid account", body: `{"account_id":" 42","login":"new-login"}`, key: "key", want: http.StatusBadRequest},
		{name: "non-numeric GitHub account", body: `{"account_id":"not-a-number","login":"new-login"}`, key: "key", want: http.StatusBadRequest},
		{name: "invalid login", body: `{"account_id":"42","login":"bad login"}`, key: "key", want: http.StatusBadRequest},
		{name: "unknown forge", body: `{"forge":"unknown.example","account_id":"42","login":"new-login"}`, key: "key", want: http.StatusBadRequest},
		{name: "missing person", body: `{"account_id":"42","login":"new-login"}`, key: "key", personErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "store not found", body: `{"account_id":"42","login":"new-login"}`, key: "key", storeErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "identity conflict", body: `{"account_id":"42","login":"new-login"}`, key: "key", storeErr: store.ErrIdentityConflict, want: http.StatusConflict},
		{name: "idempotency conflict", body: `{"account_id":"42","login":"new-login"}`, key: "key", storeErr: store.ErrIdempotencyConflict, want: http.StatusConflict},
		{name: "internal error", body: `{"account_id":"42","login":"new-login"}`, key: "key", storeErr: errors.New("database failed"), want: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &identityRenameStore{renameErr: tt.storeErr}
			s.apiPersonErr = tt.personErr
			handler := NewHandler(s, testLogger(), testOptions())
			res := serveIdentityRename(t, handler, personID, tt.body, tt.key)
			if res.Code != tt.want {
				t.Errorf("POST rename = %d %s, want %d", res.Code, res.Body, tt.want)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("response exposes internal error: %s", res.Body)
			}
		})
	}
}

func TestHandler_identityRenameRequiresAuthenticationAndPost(t *testing.T) {
	s := &identityRenameStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	path := "/v1/persons/" + uuid.NewString() + "/rename"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"account_id":"42","login":"new-login"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated rename status = %d, want 401", res.Code)
	}
	get := httptest.NewRequest(http.MethodGet, path, nil)
	get.Header.Set("Authorization", "Bearer "+testAPIKey)
	getRes := httptest.NewRecorder()
	handler.ServeHTTP(getRes, get)
	if getRes.Code != http.StatusMethodNotAllowed || getRes.Header().Get("Allow") != "POST" {
		t.Errorf("GET rename = %d, Allow %q; want 405 and POST", getRes.Code, getRes.Header().Get("Allow"))
	}
}
