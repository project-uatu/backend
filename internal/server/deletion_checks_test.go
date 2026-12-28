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

type deletionCheckStore struct {
	testStore
	op     store.IdentityOperationInput
	input  store.DeletionCheckRequest
	replay bool
	err    error
}

func (s *deletionCheckStore) CheckPrivacyDeletion(_ context.Context, op store.IdentityOperationInput, input store.DeletionCheckRequest) (store.DeletionCheck, bool, error) {
	s.op, s.input = op, input
	return store.DeletionCheck{Outcome: "due", Version: input.ExpectedVersion}, s.replay, s.err
}

func TestHandlerDeletionChecks(t *testing.T) {
	id := uuid.New()
	base := "/v1/persons/" + id.String()
	const body = `{"reason":"private-case","expected_version":2}`
	s := &deletionCheckStore{}
	handler := NewHandler(s, testLogger(), testOptions())
	request := func(path, payload, key string, auth bool, want int) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, base+path, strings.NewReader(payload))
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
			t.Fatalf("%s: %d %s, want private response with status %d", path, res.Code, res.Body, want)
		}
		return res.Body.String()
	}
	const path = "/deletion-checks"
	request(path, body, "key", false, 401)
	request(path, body, "", true, 400)
	request(path+"?force=true", body, "key", true, 400)
	request(path, `{"stage":"raw","expected_version":2,"reason":"case"}`, "key", true, 400)
	request("/deletions", body, "key", true, 404)
	if s.op.PersonID != uuid.Nil {
		t.Fatal("rejected request reached store")
	}
	created := request(path, body, "key", true, 201)
	if s.op.PersonID != id || s.op.Actor != "api" || s.op.RequestID == "" || s.op.IdempotencyKey != "key" ||
		s.input.Reason != "private-case" || s.input.ExpectedVersion != 2 || !strings.Contains(created, `"outcome":"due"`) {
		t.Fatal("missing check metadata or outcome")
	}
	s.replay = true
	if got := request(path, body, "key", true, 200); got != created {
		t.Fatal("replay response changed")
	}
	for _, tc := range []struct {
		err  error
		want int
	}{
		{store.ErrInvalidRetention, 400}, {store.ErrNotFound, 404}, {store.ErrIdentityConflict, 409},
		{store.ErrIdempotencyConflict, 409}, {errors.New("private-case"), 500},
	} {
		s.err = tc.err
		request(path, body, "key", true, tc.want)
	}
}
