// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type identityMergeRequest struct {
	TargetPersonID uuid.UUID `json:"target_person_id"`
}

func identityMergeHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger) {
			return
		}
		personID, ok := requestedPersonID(w, r, logger)
		if !ok {
			return
		}
		// The store checks existence and replay under lock. A successful
		// merge has already hidden its source from ordinary profile reads.
		key, ok := requestedIdempotencyKey(w, r, logger)
		if !ok {
			return
		}
		var input identityMergeRequest
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		if input.TargetPersonID == uuid.Nil {
			writeError(w, r, logger, http.StatusBadRequest, "target_person_id is required")
			return
		}
		if input.TargetPersonID == personID {
			writeError(w, r, logger, http.StatusBadRequest, "target_person_id must differ from the source")
			return
		}
		result, replayed, err := s.ExecuteIdentityMerge(r.Context(), store.IdentityMergeInput{
			Operation: store.IdentityOperationInput{
				Kind: store.IdentityOperationMerge, PersonID: personID, TargetPersonID: input.TargetPersonID,
				IdempotencyKey: key, Actor: "api", RequestID: r.Header.Get("X-Request-ID"),
				Evidence: json.RawMessage(`{"source":"authenticated_api"}`),
			},
			PersonID: personID, TargetPersonID: input.TargetPersonID,
		})
		if err != nil {
			switch {
			case errors.Is(err, store.ErrNotFound):
				writeError(w, r, logger, http.StatusNotFound, "person not found")
			case errors.Is(err, store.ErrIdempotencyConflict):
				writeError(w, r, logger, http.StatusConflict, "idempotency key is already assigned to another operation")
			case errors.Is(err, store.ErrIdentityConflict):
				writeError(w, r, logger, http.StatusConflict, "identity conflict")
			default:
				logger.ErrorContext(r.Context(), "merge identity", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
				writeError(w, r, logger, http.StatusInternalServerError, "failed to merge identity")
			}
			return
		}
		status := http.StatusCreated
		if replayed {
			status = http.StatusOK
		}
		writeResponseStatus(w, r, logger, status, result, nil)
	}
}
