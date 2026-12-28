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

type retentionStore struct {
	testStore
	id     uuid.UUID
	op     store.IdentityOperationInput
	change store.RetentionChange
	replay bool
	err    error
}

func (s *retentionStore) PrivacyRetention(_ context.Context, id uuid.UUID) (store.RetentionSchedule, error) {
	s.id = id
	return store.RetentionSchedule{Version: 1}, s.err
}

func (s *retentionStore) ChangePrivacyRetention(_ context.Context, op store.IdentityOperationInput, change store.RetentionChange) (store.RetentionSchedule, bool, error) {
	s.op, s.change = op, change
	return store.RetentionSchedule{Version: 2}, s.replay, s.err
}

func TestHandlerPrivacyRetention(t *testing.T) {
	id := uuid.New()
	path := "/v1/persons/" + id.String() + "/retention"
	const body = `{"expected_version":1,"reason":"private-case","release_hold":true}`
	s := &retentionStore{}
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
			t.Fatalf("%s retention: %d %s, want %d, private response", method, res.Code, res.Body, want)
		}
		return res
	}
	request(http.MethodGet, "", "", false, 401)
	request(http.MethodPost, body, "key", false, 401)
	request(http.MethodPost, body, "", true, 400)
	request(http.MethodPost, `{"unknown":true}`, "key", true, 400)
	if got := request(http.MethodDelete, "", "", true, 405).Header().Get("Allow"); got != "GET, POST" {
		t.Fatalf("Allow = %q", got)
	}
	if s.id != uuid.Nil || s.op.PersonID != uuid.Nil {
		t.Fatal("rejected request reached the store")
	}
	read := request(http.MethodGet, "", "", true, 200)
	if s.id != id || !strings.Contains(read.Body.String(), `"version":1`) {
		t.Fatalf("read: %s", read.Body)
	}
	created := request(http.MethodPost, body, "key", true, 201)
	if s.op.PersonID != id || s.op.IdempotencyKey != "key" || s.op.Actor != "api" || s.op.RequestID == "" ||
		s.change.ExpectedVersion != 1 || s.change.Reason != "private-case" || s.change.ReleaseHold == nil || !*s.change.ReleaseHold {
		t.Fatal("missing operation metadata or release request")
	}
	s.replay = true
	if res := request(http.MethodPost, body, "key", true, 200); res.Body.String() != created.Body.String() {
		t.Fatal("replay response changed")
	}
	for _, tc := range []struct {
		err  error
		want int
	}{
		{store.ErrInvalidRetention, 400}, {store.ErrExpiredHold, 400}, {store.ErrNotFound, 404},
		{store.ErrIdentityConflict, 409}, {store.ErrIdempotencyConflict, 409}, {errors.New("private-case"), 500},
	} {
		s.err = tc.err
		request(http.MethodPost, body, "key", true, tc.want)
	}
}
