// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"net/http"

	"github.com/project-uatu/backend/internal/store"
)

func privacyRedactionHandler(s apiStore, logger apiLogger) http.HandlerFunc {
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
		var input struct {
			Reason string `json:"reason"`
		}
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		result, replay, err := s.RedactPrivacyCopies(r.Context(), store.IdentityOperationInput{
			PersonID: id, Actor: "api", RequestID: r.Header.Get("X-Request-ID"), IdempotencyKey: key,
		}, input.Reason)
		switch {
		case errors.Is(err, store.ErrInvalidRedaction):
			writeError(w, r, logger, http.StatusBadRequest, "a reason of at most 500 bytes is required")
		case errors.Is(err, store.ErrNotFound):
			writeError(w, r, logger, http.StatusNotFound, "person not found")
		case errors.Is(err, store.ErrIdempotencyConflict):
			writeError(w, r, logger, http.StatusConflict, "idempotency conflict")
		case err != nil:
			logger.ErrorContext(r.Context(), "privacy redaction", "request_id", r.Header.Get("X-Request-ID"), "err", err)
			writeError(w, r, logger, http.StatusInternalServerError, "redaction failed")
		case replay:
			writeResponseStatus(w, r, logger, http.StatusOK, result, nil)
		default:
			writeResponseStatus(w, r, logger, http.StatusCreated, result, nil)
		}
	}
}
