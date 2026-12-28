// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"net/http"

	"github.com/project-uatu/backend/internal/store"
)

func retentionHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger) {
			return
		}
		id, ok := requestedPersonID(w, r, logger)
		if !ok {
			return
		}
		// Ordinary profile reads are suppressed after takedown.
		var schedule store.RetentionSchedule
		var err error
		status := http.StatusOK
		if r.Method == http.MethodPost {
			key, ok := requestedIdempotencyKey(w, r, logger)
			if !ok {
				return
			}
			var change store.RetentionChange
			if !decodeJSONBody(w, r, logger, &change) {
				return
			}
			var replay bool
			schedule, replay, err = s.ChangePrivacyRetention(r.Context(), store.IdentityOperationInput{
				PersonID: id, Actor: "api", RequestID: r.Header.Get("X-Request-ID"), IdempotencyKey: key,
			}, change)
			if !replay {
				status = http.StatusCreated
			}
		} else {
			schedule, err = s.PrivacyRetention(r.Context(), id)
		}
		switch {
		case err == nil:
			writeResponseStatus(w, r, logger, status, schedule, nil)
		case errors.Is(err, store.ErrInvalidRetention), errors.Is(err, store.ErrExpiredHold):
			writeError(w, r, logger, http.StatusBadRequest, "invalid retention policy or hold change")
		case errors.Is(err, store.ErrNotFound):
			writeError(w, r, logger, http.StatusNotFound, "retention schedule not found")
		case errors.Is(err, store.ErrIdentityConflict), errors.Is(err, store.ErrIdempotencyConflict):
			writeError(w, r, logger, http.StatusConflict, "retention state or idempotency conflict")
		default:
			logger.ErrorContext(r.Context(), "privacy retention", "request_id", r.Header.Get("X-Request-ID"), "err", err)
			writeError(w, r, logger, http.StatusInternalServerError, "retention operation failed")
		}
	}
}
