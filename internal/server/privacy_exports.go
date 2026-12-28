// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"net/http"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

func privacyExportHandler(s apiStore, logger apiLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowQueryKeys(w, r, logger) {
			return
		}
		person, ok := requestedPersonID(w, r, logger)
		if !ok {
			return
		}
		key, ok := requestedIdempotencyKey(w, r, logger)
		if !ok {
			return
		}
		op := store.IdentityOperationInput{
			PersonID: person, Actor: "api", RequestID: r.Header.Get("X-Request-ID"), IdempotencyKey: key,
		}
		if rawID := r.PathValue("export_id"); rawID != "" {
			id, err := uuid.Parse(rawID)
			if err != nil || id == uuid.Nil || r.ContentLength != 0 {
				writeError(w, r, logger, http.StatusBadRequest, "a valid export ID and empty body are required")
				return
			}
			content, format, err := s.DownloadPrivacyExport(r.Context(), op, id)
			if err != nil {
				writeExportError(w, r, logger, err)
				return
			}
			w.Header().Set("X-Content-Type-Options", "nosniff")
			if format == "csv" {
				w.Header().Set("Content-Type", "text/csv; charset=utf-8")
				w.Header().Set("Content-Disposition", `attachment; filename="activity.csv"`)
			} else {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Disposition", `attachment; filename="activity.json"`)
			}
			if _, err := w.Write(content); err != nil {
				logger.ErrorContext(r.Context(), "write export download", "request_id", op.RequestID, "err", err)
			}
			return
		}
		var req store.ExportRequest
		if !decodeJSONBody(w, r, logger, &req) {
			return
		}
		receipt, replay, err := s.CreatePrivacyExport(r.Context(), op, req)
		if err != nil {
			writeExportError(w, r, logger, err)
			return
		}
		status := http.StatusCreated
		if replay {
			status = http.StatusOK
		}
		writeResponseStatus(w, r, logger, status, receipt, nil)
	}
}

func writeExportError(w http.ResponseWriter, r *http.Request, logger apiLogger, err error) {
	switch {
	case errors.Is(err, store.ErrInvalidExport):
		writeError(w, r, logger, http.StatusBadRequest, "invalid export request")
	case errors.Is(err, store.ErrNotFound):
		writeError(w, r, logger, http.StatusNotFound, "export unavailable")
	case errors.Is(err, store.ErrExportTooLarge):
		writeError(w, r, logger, http.StatusRequestEntityTooLarge, "export too large; narrow the interval")
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeError(w, r, logger, http.StatusConflict, "idempotency conflict")
	default:
		logger.ErrorContext(r.Context(), "privacy export", "request_id", r.Header.Get("X-Request-ID"), "err", err)
		writeError(w, r, logger, http.StatusInternalServerError, "export operation failed")
	}
}
