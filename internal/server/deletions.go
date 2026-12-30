// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"unicode/utf8"

	"github.com/project-uatu/backend/internal/store"
)

func deletionHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger) {
			return
		}
		id, ok := requestedPersonID(w, r, logger)
		if !ok {
			return
		}
		key, ok := requestedIdempotencyKey(w, r, logger)
		if !ok {
			return
		}
		var raw json.RawMessage
		if !decodeJSONBody(w, r, logger, &raw) {
			return
		}
		input, ok := deletionInput(raw)
		if !ok {
			writeError(w, r, logger, http.StatusBadRequest, "provide exactly one reason and expected_version")
			return
		}
		receipt, replay, err := s.AdvancePrivacyDeletion(r.Context(), store.IdentityOperationInput{
			PersonID: id, Actor: "api", RequestID: r.Header.Get("X-Request-ID"), IdempotencyKey: key,
		}, input)
		switch {
		case errors.Is(err, store.ErrInvalidRetention):
			writeError(w, r, logger, http.StatusBadRequest, "a reason and positive expected_version are required")
		case errors.Is(err, store.ErrNotFound):
			writeError(w, r, logger, http.StatusNotFound, "retention schedule not found")
		case errors.Is(err, store.ErrIdentityConflict), errors.Is(err, store.ErrIdempotencyConflict):
			writeError(w, r, logger, http.StatusConflict, "retention state or idempotency conflict")
		case errors.Is(err, context.DeadlineExceeded):
			writeError(w, r, logger, http.StatusServiceUnavailable, "request took too long")
		case err != nil:
			logger.ErrorContext(r.Context(), "deletion failed", "request_id", r.Header.Get("X-Request-ID"))
			writeError(w, r, logger, http.StatusInternalServerError, "deletion failed")
		case replay:
			writeResponseStatus(w, r, logger, http.StatusOK, receipt, nil)
		default:
			writeResponseStatus(w, r, logger, http.StatusCreated, receipt, nil)
		}
	}
}

// decodeJSONBody already required one valid JSON value. Reject duplicate or
// case-folded fields so a second version cannot override the operator's intent.
func deletionInput(raw json.RawMessage) (store.DeletionRequest, bool) {
	var input store.DeletionRequest
	d := json.NewDecoder(bytes.NewReader(raw))
	if token, err := d.Token(); err != nil || token != json.Delim('{') || !utf8.Valid(raw) {
		return input, false
	}
	var reason, version bool
	for d.More() {
		field, err := d.Token()
		if err != nil {
			return input, false
		}
		switch field {
		case "reason":
			if reason || d.Decode(&input.Reason) != nil {
				return input, false
			}
			reason = true
		case "expected_version":
			if version || d.Decode(&input.ExpectedVersion) != nil {
				return input, false
			}
			version = true
		default:
			return input, false
		}
	}
	return input, reason && version && input.ExpectedVersion > 0 && input.Reason != ""
}
