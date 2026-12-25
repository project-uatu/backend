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

type identitySplitStore struct {
	identityRenameStore
	splitInput  store.IdentitySplitInput
	splitResult store.IdentitySplitResult
	splitErr    error
	splitReplay bool
}

func (s *identitySplitStore) ExecuteIdentitySplit(_ context.Context, input store.IdentitySplitInput) (store.IdentitySplitResult, bool, error) {
	s.splitInput = input
	if s.splitErr != nil {
		return store.IdentitySplitResult{}, false, s.splitErr
	}
	if s.splitResult.OperationID == uuid.Nil {
		target := input.TargetPersonID
		if target == uuid.Nil {
			target = uuid.New()
		}
		s.splitResult = store.IdentitySplitResult{
			OperationID: uuid.New(), SourcePersonID: input.PersonID, TargetPersonID: target,
			ClaimIDs: []uuid.UUID{uuid.New()}, NormalizerVersion: 1000,
		}
	}
	return s.splitResult, s.splitReplay, nil
}

func serveIdentitySplit(t *testing.T, handler http.Handler, personID uuid.UUID, body, key string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/persons/"+personID.String()+"/split", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func TestHandler_identitySplit(t *testing.T) {
	personID := uuid.New()
	s := &identitySplitStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	body := `{"keys":[{"kind":"login","value":"octocat"}]}`
	res := serveIdentitySplit(t, handler, personID, body, "split-1")
	if res.Code != http.StatusCreated {
		t.Fatalf("POST split = %d %s, want 201", res.Code, res.Body)
	}
	var response struct {
		Data store.IdentitySplitResult `json:"data"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode split response: %v", err)
	}
	if response.Data.OperationID == uuid.Nil || response.Data.SourcePersonID != personID ||
		response.Data.TargetPersonID == uuid.Nil || response.Data.TargetPersonID == personID ||
		len(response.Data.ClaimIDs) != 1 || response.Data.NormalizerVersion != 1000 {
		t.Errorf("split response = %+v, want new target and generation metadata", response.Data)
	}
	for _, private := range []string{"octocat", `"value"`, `"keys"`} {
		if strings.Contains(res.Body.String(), private) {
			t.Errorf("split response contains %q: %s", private, res.Body)
		}
	}
	if len(s.splitInput.Keys) != 1 || s.splitInput.Keys[0].Normalized != "octocat" ||
		s.splitInput.Keys[0].ForgeInstanceID == nil || s.splitInput.Operation.RequestID == "" {
		t.Errorf("split input = %+v, want normalized key and operation metadata", s.splitInput)
	}
	s.splitReplay = true
	replay := serveIdentitySplit(t, handler, personID, body, "split-1")
	if replay.Code != http.StatusOK {
		t.Errorf("split replay status = %d, want 200", replay.Code)
	}

	target := uuid.New()
	s.splitReplay = false
	s.splitResult = store.IdentitySplitResult{}
	existing := serveIdentitySplit(t, handler, personID,
		`{"target_person_id":"`+target.String()+`","keys":[{"kind":"login","value":"octocat"}]}`, "split-existing")
	if existing.Code != http.StatusCreated {
		t.Fatalf("POST split with existing target = %d %s, want 201", existing.Code, existing.Body)
	}
	var existingResponse struct {
		Data store.IdentitySplitResult `json:"data"`
	}
	if err := json.Unmarshal(existing.Body.Bytes(), &existingResponse); err != nil {
		t.Fatalf("decode existing target response: %v", err)
	}
	if existingResponse.Data.TargetPersonID != target {
		t.Errorf("existing target = %s, want %s", existingResponse.Data.TargetPersonID, target)
	}
}

func TestHandler_identitySplitRejectsInvalidRequests(t *testing.T) {
	personID := uuid.New()
	tests := []struct {
		name      string
		body      string
		key       string
		personErr error
		storeErr  error
		want      int
	}{
		{name: "missing key", body: `{"keys":[{"kind":"login","value":"octocat"}]}`, want: http.StatusBadRequest},
		{name: "invalid JSON", body: `{`, key: "key", want: http.StatusBadRequest},
		{name: "empty keys", body: `{"keys":[]}`, key: "key", want: http.StatusBadRequest},
		{name: "invalid kind", body: `{"keys":[{"kind":"name","value":"Octo Cat"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "email with forge", body: `{"keys":[{"kind":"email","value":"writer@example.com","forge":"github.com"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "invalid email", body: `{"keys":[{"kind":"email","value":"not-an-email"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "invalid login", body: `{"keys":[{"kind":"login","value":"bad login"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "unknown forge", body: `{"keys":[{"kind":"login","value":"octocat","forge":"unknown.example"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "missing person", body: `{"keys":[{"kind":"login","value":"octocat"}]}`, key: "key", personErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "store not found", body: `{"keys":[{"kind":"login","value":"octocat"}]}`, key: "key", storeErr: store.ErrNotFound, want: http.StatusNotFound},
		{name: "identity conflict", body: `{"keys":[{"kind":"login","value":"octocat"}]}`, key: "key", storeErr: store.ErrIdentityConflict, want: http.StatusConflict},
		{name: "idempotency conflict", body: `{"keys":[{"kind":"login","value":"octocat"}]}`, key: "key", storeErr: store.ErrIdempotencyConflict, want: http.StatusConflict},
		{name: "internal error", body: `{"keys":[{"kind":"login","value":"octocat"}]}`, key: "key", storeErr: errors.New("database failed"), want: http.StatusInternalServerError},
		{name: "source is target", body: `{"target_person_id":"` + personID.String() + `","keys":[{"kind":"login","value":"octocat"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "zero target", body: `{"target_person_id":"00000000-0000-0000-0000-000000000000","keys":[{"kind":"login","value":"octocat"}]}`, key: "key", want: http.StatusBadRequest},
		{name: "display name too long", body: `{"display_name":"` + strings.Repeat("x", 201) + `","keys":[{"kind":"login","value":"octocat"}]}`, key: "key", want: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &identitySplitStore{splitErr: tt.storeErr}
			s.apiPersonErr = tt.personErr
			handler := NewHandler(s, testLogger(), testOptions())
			res := serveIdentitySplit(t, handler, personID, tt.body, tt.key)
			if res.Code != tt.want {
				t.Errorf("POST split = %d %s, want %d", res.Code, res.Body, tt.want)
			}
			if strings.Contains(res.Body.String(), "database failed") {
				t.Errorf("response exposes internal error: %s", res.Body)
			}
		})
	}
}

func TestHandler_identitySplitRequiresAuthenticationAndPost(t *testing.T) {
	s := &identitySplitStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	path := "/v1/persons/" + uuid.NewString() + "/split"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"keys":[{"kind":"login","value":"octocat"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "key")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated split status = %d, want 401", res.Code)
	}
	get := httptest.NewRequest(http.MethodGet, path, nil)
	get.Header.Set("Authorization", "Bearer "+testAPIKey)
	getRes := httptest.NewRecorder()
	handler.ServeHTTP(getRes, get)
	if getRes.Code != http.StatusMethodNotAllowed || getRes.Header().Get("Allow") != "POST" {
		t.Errorf("GET split = %d, Allow %q; want 405 and POST", getRes.Code, getRes.Header().Get("Allow"))
	}
}
