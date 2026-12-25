// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/identity"
	"github.com/project-uatu/backend/internal/store"
)

type identityClaimSubmissionRequest struct {
	Kind        string         `json:"kind"`
	Value       string         `json:"value"`
	Forge       string         `json:"forge,omitempty"`
	Disposition string         `json:"disposition,omitempty"`
	ReviewedBy  string         `json:"reviewed_by,omitempty"`
	Evidence    map[string]any `json:"evidence,omitempty"`
}

func identityClaimSubmissionHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger) {
			return
		}
		personID, ok := requestedPersonID(w, r, logger)
		if !ok {
			return
		}
		if _, ok := requirePerson(w, r, s, logger, personID); !ok {
			return
		}
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 {
			writeError(w, r, logger, http.StatusBadRequest, "exactly one Idempotency-Key is required")
			return
		}
		key := keys[0]
		if strings.TrimSpace(key) != key || strings.ContainsRune(key, '\x00') || len(key) < 1 || len(key) > 200 {
			writeError(w, r, logger, http.StatusBadRequest, "Idempotency-Key must contain 1 to 200 bytes")
			return
		}
		var input identityClaimSubmissionRequest
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		kind := identity.Kind(input.Kind)
		if kind != identity.KindLogin && kind != identity.KindEmail && kind != identity.KindAccountID {
			writeError(w, r, logger, http.StatusBadRequest, "identity kind must be login, email or account_id")
			return
		}
		disposition := input.Disposition
		if disposition == "" {
			disposition = "proposed"
		}
		switch disposition {
		case "proposed", "rejected", "conflict", "accepted":
		default:
			writeError(w, r, logger, http.StatusBadRequest, "disposition must be proposed, rejected, conflict or accepted")
			return
		}
		method := "api_claim"
		reviewedBy := ""
		if disposition == "accepted" {
			if input.ReviewedBy == "" {
				writeError(w, r, logger, http.StatusBadRequest, "accepted claims require reviewed_by")
				return
			}
			method, reviewedBy = "manual", input.ReviewedBy
		} else if input.ReviewedBy != "" {
			writeError(w, r, logger, http.StatusBadRequest, "reviewed_by is only valid for accepted claims")
			return
		}

		var forge store.ForgeInstance
		var profile store.SourceProfile
		if kind == identity.KindEmail {
			if input.Forge != "" {
				writeError(w, r, logger, http.StatusBadRequest, "email claims must not specify a forge")
				return
			}
		} else {
			host := input.Forge
			if host == "" {
				host = defaultForgeHost
			}
			var err error
			forge, profile, err = s.ForgeForHost(r.Context(), host)
			if errors.Is(err, store.ErrUnknownForge) {
				writeError(w, r, logger, http.StatusBadRequest, "forge is not supported")
				return
			}
			if err != nil {
				logger.ErrorContext(r.Context(), "load forge for identity claim", "request_id", r.Header.Get("X-Request-ID"), "err", err)
				writeError(w, r, logger, http.StatusInternalServerError, "failed to load forge")
				return
			}
			if forge.ID == uuid.Nil {
				writeError(w, r, logger, http.StatusInternalServerError, "forge instance is unavailable")
				return
			}
		}

		value := input.Value
		var normalized string
		var err error
		switch kind {
		case identity.KindEmail:
			value = strings.TrimSpace(value)
			if len(value) > 320 {
				writeError(w, r, logger, http.StatusBadRequest, "email identifier is too long")
				return
			}
			normalized, err = normalizeEmailIdentifier(value)
		case identity.KindLogin:
			if !validLogin(profile, value) {
				writeError(w, r, logger, http.StatusBadRequest, "login identifier is invalid")
				return
			}
			normalized, err = identity.Normalize(profile.Provider, kind, value)
		case identity.KindAccountID:
			normalized, err = identity.Normalize(profile.Provider, kind, value)
		}
		if err != nil {
			writeError(w, r, logger, http.StatusBadRequest, "identity value is invalid")
			return
		}
		evidence := input.Evidence
		if evidence == nil {
			evidence = map[string]any{}
		}
		evidenceJSON, err := json.Marshal(evidence)
		if err != nil {
			writeError(w, r, logger, http.StatusBadRequest, "identity claim evidence is invalid")
			return
		}
		var forgeInstanceID *uuid.UUID
		if kind != identity.KindEmail {
			forgeInstanceID = &forge.ID
		}
		claim := store.IdentityClaimInput{
			IdentityKey: store.IdentityKey{
				Kind: string(kind), Value: value, Normalized: normalized, ForgeInstanceID: forgeInstanceID,
			},
			PersonID: personID, Method: method, AssertedBy: "api", ReviewedBy: reviewedBy,
			Evidence: evidenceJSON, Disposition: disposition,
		}
		result, replayed, err := s.ExecuteIdentityClaimSubmission(r.Context(), store.IdentityClaimSubmissionInput{
			Operation: store.IdentityOperationInput{
				Kind: store.IdentityOperationClaim, PersonID: personID, IdempotencyKey: key,
				Actor: "api", RequestID: r.Header.Get("X-Request-ID"),
				Evidence: json.RawMessage(`{"source":"authenticated_api"}`),
			},
			Claim: claim,
		})
		if err != nil {
			switch {
			case errors.Is(err, store.ErrNotFound):
				writeError(w, r, logger, http.StatusNotFound, "person or forge not found")
			case errors.Is(err, store.ErrIdempotencyConflict):
				writeError(w, r, logger, http.StatusConflict, "idempotency key is already assigned to another operation")
			case errors.Is(err, store.ErrIdentityConflict):
				writeError(w, r, logger, http.StatusConflict, "identity conflict")
			default:
				logger.ErrorContext(r.Context(), "submit identity claim", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
				writeError(w, r, logger, http.StatusInternalServerError, "failed to submit identity claim")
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
