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

type identitySplitKeyRequest struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
	Forge string `json:"forge,omitempty"`
}

type identitySplitRequest struct {
	TargetPersonID *uuid.UUID                `json:"target_person_id,omitempty"`
	DisplayName    *string                   `json:"display_name,omitempty"`
	Keys           []identitySplitKeyRequest `json:"keys"`
}

func identitySplitHandler(s apiStore, logger apiLogger) http.HandlerFunc {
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
		key, ok := requestedIdempotencyKey(w, r, logger)
		if !ok {
			return
		}
		var input identitySplitRequest
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		if len(input.Keys) == 0 || len(input.Keys) > 100 {
			writeError(w, r, logger, http.StatusBadRequest, "keys must contain 1 to 100 identities")
			return
		}
		if input.TargetPersonID != nil && *input.TargetPersonID == uuid.Nil {
			writeError(w, r, logger, http.StatusBadRequest, "target_person_id must be a nonzero UUID")
			return
		}
		if input.TargetPersonID != nil && *input.TargetPersonID == personID {
			writeError(w, r, logger, http.StatusBadRequest, "target_person_id must differ from the source")
			return
		}
		if input.DisplayName != nil && len(*input.DisplayName) > 200 {
			writeError(w, r, logger, http.StatusBadRequest, "display_name is too long")
			return
		}
		keys := make([]store.IdentityKey, 0, len(input.Keys))
		for _, item := range input.Keys {
			kind := identity.Kind(item.Kind)
			if kind != identity.KindLogin && kind != identity.KindEmail && kind != identity.KindAccountID {
				writeError(w, r, logger, http.StatusBadRequest, "identity kind must be login, email or account_id")
				return
			}
			var forge store.ForgeInstance
			var profile store.SourceProfile
			var forgeInstanceID *uuid.UUID
			if kind == identity.KindEmail {
				if item.Forge != "" {
					writeError(w, r, logger, http.StatusBadRequest, "email keys must not specify a forge")
					return
				}
			} else {
				host := item.Forge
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
					logger.ErrorContext(r.Context(), "load forge for identity split", "request_id", r.Header.Get("X-Request-ID"), "err", err)
					writeError(w, r, logger, http.StatusInternalServerError, "failed to load forge")
					return
				}
				if forge.ID == uuid.Nil {
					writeError(w, r, logger, http.StatusInternalServerError, "forge instance is unavailable")
					return
				}
				forgeInstanceID = &forge.ID
			}
			value := item.Value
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
			keys = append(keys, store.IdentityKey{
				Kind: string(kind), Value: value, Normalized: normalized, ForgeInstanceID: forgeInstanceID,
			})
		}
		var targetID uuid.UUID
		if input.TargetPersonID != nil {
			targetID = *input.TargetPersonID
		}
		result, replayed, err := s.ExecuteIdentitySplit(r.Context(), store.IdentitySplitInput{
			Operation: store.IdentityOperationInput{
				Kind: store.IdentityOperationSplit, PersonID: personID, TargetPersonID: targetID,
				IdempotencyKey: key, Actor: "api", RequestID: r.Header.Get("X-Request-ID"),
				Evidence: json.RawMessage(`{"source":"authenticated_api"}`),
			},
			PersonID: personID, TargetPersonID: targetID, DisplayName: input.DisplayName, Keys: keys,
		})
		if err != nil {
			switch {
			case errors.Is(err, store.ErrNotFound):
				writeError(w, r, logger, http.StatusNotFound, "person, forge or identity key not found")
			case errors.Is(err, store.ErrIdempotencyConflict):
				writeError(w, r, logger, http.StatusConflict, "idempotency key is already assigned to another operation")
			case errors.Is(err, store.ErrIdentityConflict):
				writeError(w, r, logger, http.StatusConflict, "identity conflict")
			default:
				logger.ErrorContext(r.Context(), "split identity", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
				writeError(w, r, logger, http.StatusInternalServerError, "failed to split identity")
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
