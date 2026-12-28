// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type redactionStore struct {
	testStore
	op     store.IdentityOperationInput
	reason string
	replay bool
	err    error
}

func (s *redactionStore) RedactPrivacyCopies(_ context.Context, op store.IdentityOperationInput, reason string) (store.RedactionResult, bool, error) {
	s.op, s.reason = op, reason
	return store.RedactionResult{RevokedExports: 2}, s.replay, s.err
}

func TestHandlerPrivacyRedaction(t *testing.T) {
	person := uuid.New()
	path := "/v1/persons/" + person.String() + "/redactions"
	const body = `{"reason":"private-case"}`
	s := &redactionStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	request := func(method, payload, key string, auth bool, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(payload))
		if auth {
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want || res.Header().Get("Cache-Control") != "no-store" || strings.Contains(res.Body.String(), "private-case") {
			t.Fatalf("redact: %d %s, want private response with status %d", res.Code, res.Body, want)
		}
		return res
	}
	request(http.MethodPost, body, "key", false, 401)
	request(http.MethodPost, body, "", true, 400)
	request(http.MethodPost, `{"raw":true}`, "key", true, 400)
	if got := request(http.MethodGet, "", "", true, 405).Header().Get("Allow"); got != "POST" {
		t.Fatalf("Allow = %q", got)
	}
	if s.op.PersonID != uuid.Nil {
		t.Fatal("rejected request reached store")
	}
	created := request(http.MethodPost, body, "key", true, 201)
	if s.op.PersonID != person || s.op.IdempotencyKey != "key" || s.op.Actor != "api" || s.op.RequestID == "" ||
		s.reason != "private-case" || !strings.Contains(created.Body.String(), `"revoked_exports":2`) {
		t.Fatal("missing redaction metadata or count")
	}
	s.replay = true
	if got := request(http.MethodPost, body, "key", true, 200); got.Body.String() != created.Body.String() {
		t.Fatal("replay response changed")
	}
	for _, tc := range []struct {
		err  error
		want int
	}{
		{store.ErrInvalidRedaction, 400}, {store.ErrNotFound, 404},
		{store.ErrIdempotencyConflict, 409}, {errors.New("private-case"), 500},
	} {
		s.err = tc.err
		request(http.MethodPost, body, "key", true, tc.want)
	}
}
