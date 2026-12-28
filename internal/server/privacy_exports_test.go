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

type exportStore struct {
	testStore
	op      store.IdentityOperationInput
	request store.ExportRequest
	id      uuid.UUID
	replay  bool
	err     error
}

func (s *exportStore) CreatePrivacyExport(_ context.Context, op store.IdentityOperationInput, req store.ExportRequest) (store.ExportReceipt, bool, error) {
	s.op, s.request = op, req
	return store.ExportReceipt{ExportID: s.id, Format: req.Format}, s.replay, s.err
}

func (s *exportStore) DownloadPrivacyExport(_ context.Context, op store.IdentityOperationInput, id uuid.UUID) ([]byte, string, error) {
	s.op = op
	if id != s.id {
		return nil, "", store.ErrNotFound
	}
	if s.request.Format == "csv" {
		return []byte("date,source,kind,count\n"), "csv", s.err
	}
	return []byte("[]"), "json", s.err
}

func TestHandlerPrivacyExports(t *testing.T) {
	person := uuid.New()
	s := &exportStore{id: uuid.New()}
	handler := NewHandler(s, testLogger(), testOptions())
	create := "/v1/persons/" + person.String() + "/exports"
	download := create + "/" + s.id.String() + "/downloads"
	const body = `{"purpose":"private-case","recipient":"team-42","format":"csv","from":"2026-01-01T00:00:00Z","to":"2026-02-01T00:00:00Z"}`
	request := func(path, payload, key string, auth bool, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
		if auth {
			req.Header.Set("Authorization", "Bearer "+testAPIKey)
		}
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want || res.Header().Get("Cache-Control") != "no-store" ||
			strings.Contains(res.Body.String(), "private-case") || strings.Contains(res.Body.String(), "team-42") {
			t.Fatalf("%s: %d %s, want private response with status %d", path, res.Code, res.Body, want)
		}
		return res
	}
	for _, path := range []string{create, download} {
		request(path, "", "key", false, 401)
		request(path, "", "", true, 400)
		request(path+"?raw=true", "", "key", true, 400)
	}
	request(create, `{"include_raw":true}`, "key", true, 400)
	request(download, body, "key", true, 400)
	request(create+"/bad/downloads", "", "key", true, 400)
	if s.op.PersonID != uuid.Nil {
		t.Fatal("invalid request reached store")
	}
	res := request(create, body, "create", true, 201)
	if s.op.PersonID != person || s.op.Actor != "api" || s.op.RequestID == "" || s.op.IdempotencyKey != "create" ||
		s.request.Recipient != "team-42" || s.request.Purpose != "private-case" || !strings.Contains(res.Body.String(), s.id.String()) {
		t.Fatal("missing export metadata")
	}
	s.replay = true
	request(create, body, "create", true, 200)
	res = request(download, "", "download", true, 200)
	if s.op.IdempotencyKey != "download" || s.op.PersonID != person || res.Body.String() != "date,source,kind,count\n" ||
		res.Header().Get("Content-Type") != "text/csv; charset=utf-8" || res.Header().Get("Content-Disposition") != `attachment; filename="activity.csv"` {
		t.Fatal("invalid CSV download")
	}
	s.request.Format = "json"
	res = request(download, "", "download", true, 200)
	if res.Body.String() != "[]" || res.Header().Get("Content-Type") != "application/json" {
		t.Fatal("invalid JSON download")
	}
	for _, tc := range []struct {
		err  error
		want int
	}{
		{store.ErrInvalidExport, 400}, {store.ErrNotFound, 404}, {store.ErrIdempotencyConflict, 409},
		{store.ErrExportTooLarge, 413}, {errors.New("private-case"), 500},
	} {
		s.err = tc.err
		request(create, body, "create", true, tc.want)
		request(download, "", "download", true, tc.want)
	}
}
