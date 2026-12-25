// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/identity"
	"github.com/project-uatu/backend/internal/store"
)

type identityRenameRequest struct {
	Forge     string `json:"forge,omitempty"`
	AccountID string `json:"account_id"`
	Login     string `json:"login"`
}

func identityRenameHandler(s apiStore, logger apiLogger) http.HandlerFunc {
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
		var input identityRenameRequest
		if !decodeJSONBody(w, r, logger, &input) {
			return
		}
		if input.AccountID == "" || len(input.AccountID) > 128 || input.Login == "" {
			writeError(w, r, logger, http.StatusBadRequest, "account_id and login are required")
			return
		}
		host := input.Forge
		if host == "" {
			host = defaultForgeHost
		}
		forge, profile, err := s.ForgeForHost(r.Context(), host)
		if errors.Is(err, store.ErrUnknownForge) {
			writeError(w, r, logger, http.StatusBadRequest, "forge is not supported")
			return
		}
		if err != nil {
			logger.ErrorContext(r.Context(), "load forge for identity rename", "request_id", r.Header.Get("X-Request-ID"), "err", err)
			writeError(w, r, logger, http.StatusInternalServerError, "failed to load forge")
			return
		}
		if forge.ID == uuid.Nil {
			writeError(w, r, logger, http.StatusInternalServerError, "forge instance is unavailable")
			return
		}
		accountID, err := identity.Normalize(profile.Provider, identity.KindAccountID, input.AccountID)
		if err != nil {
			writeError(w, r, logger, http.StatusBadRequest, "account ID is invalid")
			return
		}
		if profile.Provider == "github" {
			parsedID, err := strconv.ParseInt(accountID, 10, 64)
			if err != nil || parsedID <= 0 {
				writeError(w, r, logger, http.StatusBadRequest, "GitHub account ID must be a positive integer")
				return
			}
		}
		if !validLogin(profile, input.Login) {
			writeError(w, r, logger, http.StatusBadRequest, "login identifier is invalid")
			return
		}
		if _, err := identity.Normalize(profile.Provider, identity.KindLogin, input.Login); err != nil {
			writeError(w, r, logger, http.StatusBadRequest, "login identifier is invalid")
			return
		}
		result, replayed, err := s.ExecuteIdentityRename(r.Context(), store.IdentityRenameInput{
			Operation: store.IdentityOperationInput{
				Kind: store.IdentityOperationRename, PersonID: personID, IdempotencyKey: key,
				Actor: "api", RequestID: r.Header.Get("X-Request-ID"),
				Evidence: json.RawMessage(`{"source":"authenticated_api"}`),
			},
			PersonID: personID, ForgeInstanceID: forge.ID, AccountID: accountID, NewLogin: input.Login,
		})
		if err != nil {
			switch {
			case errors.Is(err, store.ErrNotFound):
				writeError(w, r, logger, http.StatusNotFound, "person, forge or source account not found")
			case errors.Is(err, store.ErrIdempotencyConflict):
				writeError(w, r, logger, http.StatusConflict, "idempotency key is already assigned to another operation")
			case errors.Is(err, store.ErrIdentityConflict):
				writeError(w, r, logger, http.StatusConflict, "identity conflict")
			default:
				logger.ErrorContext(r.Context(), "rename identity", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
				writeError(w, r, logger, http.StatusInternalServerError, "failed to rename identity")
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
