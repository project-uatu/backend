// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"net/http"

	"github.com/project-uatu/backend/internal/store"
)

func deletionCheckHandler(s apiStore, logger apiLogger) http.HandlerFunc {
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
		var input store.DeletionCheckRequest
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		check, replay, err := s.CheckPrivacyDeletion(r.Context(), store.IdentityOperationInput{
			PersonID: id, Actor: "api", RequestID: r.Header.Get("X-Request-ID"), IdempotencyKey: key,
		}, input)
		switch {
		case errors.Is(err, store.ErrInvalidRetention):
			writeError(w, r, logger, http.StatusBadRequest, "a reason and positive expected_version are required")
		case errors.Is(err, store.ErrNotFound):
			writeError(w, r, logger, http.StatusNotFound, "retention schedule not found")
		case errors.Is(err, store.ErrIdentityConflict), errors.Is(err, store.ErrIdempotencyConflict):
			writeError(w, r, logger, http.StatusConflict, "retention state or idempotency conflict")
		case err != nil:
			logger.ErrorContext(r.Context(), "deletion check", "request_id", r.Header.Get("X-Request-ID"), "err", err)
			writeError(w, r, logger, http.StatusInternalServerError, "deletion check failed")
		case replay:
			writeResponseStatus(w, r, logger, http.StatusOK, check, nil)
		default:
			writeResponseStatus(w, r, logger, http.StatusCreated, check, nil)
		}
	}
}
