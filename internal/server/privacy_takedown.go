// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/project-uatu/backend/internal/store"
)

type privacyTakedownRequest struct {
	Reason          string                        `json:"reason"`
	LegalHoldUntil  *time.Time                    `json:"legal_hold_until,omitempty"`
	RetentionPolicy *store.PrivacyRetentionPolicy `json:"retention_policy,omitempty"`
}

func privacyTakedownHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger) {
			return
		}
		personID, ok := requestedPersonID(w, r, logger)
		if !ok {
			return
		}
		// The operation checks existence and replay even when normal profile
		// reads are suppressed or a previously valid hold has expired.
		key, ok := requestedIdempotencyKey(w, r, logger)
		if !ok {
			return
		}
		var input privacyTakedownRequest
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		input.Reason = strings.TrimSpace(input.Reason)
		if input.Reason == "" || len(input.Reason) > 500 {
			writeError(w, r, logger, http.StatusBadRequest, "reason is required and must be at most 500 bytes")
			return
		}
		if input.RetentionPolicy != nil {
			policy := input.RetentionPolicy
			if policy.RawDays < 0 || policy.DerivedDays < 0 || policy.AuditDays < 0 || policy.BackupDays < 0 ||
				policy.RawDays > 36500 || policy.DerivedDays > 36500 || policy.AuditDays > 36500 || policy.BackupDays > 36500 {
				writeError(w, r, logger, http.StatusBadRequest, "retention periods must be between 0 and 36500 days")
				return
			}
		}
		result, replayed, err := s.ExecutePrivacyTakedown(r.Context(), store.PrivacyTakedownInput{
			Operation: store.IdentityOperationInput{
				Kind: store.IdentityOperationTakedown, PersonID: personID, IdempotencyKey: key,
				Actor: "api", RequestID: r.Header.Get("X-Request-ID"),
				Evidence: json.RawMessage(`{"source":"authenticated_api"}`),
			},
			PersonID: personID, Reason: input.Reason, LegalHoldUntil: input.LegalHoldUntil,
			RetentionPolicy: input.RetentionPolicy,
		})
		if err != nil {
			switch {
			case errors.Is(err, store.ErrExpiredHold):
				writeError(w, r, logger, http.StatusBadRequest, "legal_hold_until must be in the future")
			case errors.Is(err, store.ErrNotFound):
				writeError(w, r, logger, http.StatusNotFound, "person not found")
			case errors.Is(err, store.ErrIdempotencyConflict):
				writeError(w, r, logger, http.StatusConflict, "idempotency key is already assigned to another operation")
			case errors.Is(err, store.ErrIdentityConflict):
				writeError(w, r, logger, http.StatusConflict, "privacy conflict")
			default:
				logger.ErrorContext(r.Context(), "take down identity", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
				writeError(w, r, logger, http.StatusInternalServerError, "failed to take down identity")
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
