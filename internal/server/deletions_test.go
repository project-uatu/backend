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

type deletionStore struct {
	testStore
	op      store.IdentityOperationInput
	request store.DeletionRequest
	receipt store.DeletionReceipt
	replay  bool
	failure error
}

func (s *deletionStore) AdvancePrivacyDeletion(_ context.Context, op store.IdentityOperationInput, req store.DeletionRequest) (store.DeletionReceipt, bool, error) {
	s.op, s.request = op, req
	return s.receipt, s.replay, s.failure
}

func TestHandlerDeletions(t *testing.T) {
	person := uuid.New()
	path := "/v1/persons/" + person.String() + "/deletions"
	const body = `{"reason":"private-case","expected_version":2}`
	s := &deletionStore{receipt: store.DeletionReceipt{OperationID: uuid.New(), Outcome: "more"}}
	options := testOptions()
	handler := NewHandler(s, testLogger(), options)
	send := func(method, suffix, payload string, status int, change func(http.Header)) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path+suffix, strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+testAPIKey)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "private-key")
		req.Header.Set("X-Request-ID", "spoofed")
		if change != nil {
			change(req.Header)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != status || res.Header().Get("Cache-Control") != "no-store" ||
			strings.Contains(res.Body.String(), "private-") || res.Header().Get("X-Request-ID") == "" {
			t.Fatalf("want private %d response, got %d %s", status, res.Code, res.Body)
		}
		return res
	}
	send("POST", "", body, 404, nil)
	options.EnableDeletions = true
	handler = NewHandler(s, testLogger(), options)
	send("POST", "", body, 401, func(h http.Header) { h.Del("Authorization") })
	send("POST", "", body, 401, func(h http.Header) { h.Add("Authorization", "Bearer invalid") })
	send("POST", "", body, 400, func(h http.Header) { h.Del("Idempotency-Key") })
	send("POST", "", body, 400, func(h http.Header) { h.Add("Idempotency-Key", "other") })
	send("POST", "", body, 415, func(h http.Header) { h.Set("Content-Type", "text/plain") })
	send("POST", "?force=true", body, 400, nil)
	send("POST", "", strings.Repeat(" ", maxRequestBody)+body, 413, nil)
	for _, invalid := range []string{
		`null`, `{}`, body + body, `{"expected_version":1,"reason":"x","stage":"raw"}`,
		`{"expected_version":1,"expected_version":2,"reason":"x"}`,
		`{"expected_version":1,"reason":"x","reason":"y"}`,
		`{"EXPECTED_VERSION":1,"reason":"x"}`, `{"expected_version":0,"reason":"x"}`,
	} {
		send("POST", "", invalid, 400, nil)
	}
	if got := send("GET", "", "", 405, nil).Header().Get("Allow"); got != "POST" {
		t.Fatalf("Allow = %q", got)
	}
	if s.op.PersonID != uuid.Nil {
		t.Fatal("rejected request reached the store")
	}
	created := send("POST", "", body, 201, nil)
	if s.op.PersonID != person || s.op.Actor != "api" || s.op.IdempotencyKey != "private-key" ||
		s.op.RequestID == "spoofed" || s.op.RequestID != created.Header().Get("X-Request-ID") ||
		s.request.Reason != "private-case" || s.request.ExpectedVersion != 2 ||
		!strings.Contains(created.Body.String(), s.receipt.OperationID.String()) || !strings.Contains(created.Body.String(), `"outcome":"more"`) {
		t.Fatal("missing operation metadata or safe receipt")
	}
	s.replay = true
	if got := send("POST", "", body, 200, nil); got.Body.String() != created.Body.String() {
		t.Fatal("replay changed the receipt")
	}
	for _, tc := range []struct {
		err    error
		status int
	}{
		{store.ErrInvalidRetention, 400}, {store.ErrNotFound, 404}, {store.ErrIdentityConflict, 409},
		{store.ErrIdempotencyConflict, 409}, {context.DeadlineExceeded, 503}, {errors.New("private-case"), 500},
	} {
		s.failure = tc.err
		send("POST", "", body, tc.status, nil)
	}
}
