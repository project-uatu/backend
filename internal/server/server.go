// SPDX-License-Identifier: Apache-2.0

// Package server exposes Uatu's stored results over HTTP.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/store"
)

type historyStore interface {
	CoverageForPerson(context.Context, uuid.UUID, time.Time, time.Time) ([]store.CoverageInterval, error)
	ContributionCounts(context.Context, uuid.UUID, time.Time, time.Time) ([]store.ContributionCount, error)
	Ready(context.Context) error
}

const (
	apiTimeout      = 10 * time.Second
	readyTimeout    = 2 * time.Second
	shutdownTimeout = 10 * time.Second
)

// ReadyFunc reports whether a process can do useful work.
type ReadyFunc func(context.Context) error

// NewHealthHandler returns a handler serving only /healthz and /readyz, for
// processes such as the collector that have no API.
func NewHealthHandler(ready ReadyFunc, logger *slog.Logger) http.Handler {
	return newHealthMux(ready, logger)
}

// newHealthMux serves liveness and readiness. Liveness never checks the
// database, so a database outage does not restart pods; readiness does.
func newHealthMux(ready ReadyFunc, logger *slog.Logger) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
		defer cancel()
		if err := ready(ctx); err != nil {
			logger.WarnContext(r.Context(), "readiness check failed", "err", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

type pageMetadata struct {
	NextCursor string `json:"next_cursor,omitempty"`
	HasMore    bool   `json:"has_more"`
	Total      *int64 `json:"total,omitempty"`
	// Totals counts the listed jobs per status for the whole job list.
	Totals map[string]int64 `json:"totals,omitempty"`
}

// NewHandler returns the HTTP handler for health and authenticated API routes.
func NewHandler(s apiStore, logger *slog.Logger, options Options) http.Handler {
	mux := newHealthMux(s.Ready, logger)
	registerAPI(mux, s, logger)
	mux.HandleFunc("GET /v1/persons/{id}/coverage", coverageHandler(s, logger))
	mux.HandleFunc("GET /v1/persons/{id}/counts", countsHandler(s, logger))
	patterns := []string{
		"/v1/persons",
		"/v1/persons/{id}",
		"/v1/persons/{id}/identity-claims",
		"/v1/persons/{id}/rename",
		"/v1/persons/{id}/split",
		"/v1/persons/{id}/merge",
		"/v1/persons/{id}/takedown",
		"/v1/persons/{id}/retention",
		"/v1/persons/{id}/deletion-checks",
		"/v1/persons/{id}/redactions",
		"/v1/persons/{id}/exports",
		"/v1/persons/{id}/exports/{export_id}/downloads",
		"/v1/persons/{id}/sync",
		"/v1/persons/{id}/activity",
		"/v1/persons/{id}/summary",
		"/v1/persons/{id}/projects",
		"/v1/persons/{id}/coverage",
		"/v1/persons/{id}/counts",
		"/v1/projects",
		"/v1/projects/contributors",
		"/v1/jobs",
		"/v1/jobs/{id}",
	}
	if options.EnableDeletions {
		const path = "/v1/persons/{id}/deletions"
		mux.HandleFunc("POST "+path, deletionHandler(s, logger))
		patterns = append(patterns, path)
	}
	for _, pattern := range patterns {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Allow", apiRouteAllow(pattern))
			writeError(w, r, logger, http.StatusMethodNotAllowed, "method not allowed")
		})
	}
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, logger, http.StatusNotFound, "API route not found")
	})
	return secureAPI(mux, options, logger)
}

func apiRouteAllow(pattern string) string {
	switch pattern {
	case "/v1/persons", "/v1/persons/{id}/retention":
		return "GET, POST"
	case "/v1/persons/{id}":
		return "GET, PATCH"
	case "/v1/persons/{id}/identity-claims",
		"/v1/persons/{id}/deletion-checks",
		"/v1/persons/{id}/deletions",
		"/v1/persons/{id}/redactions",
		"/v1/persons/{id}/exports",
		"/v1/persons/{id}/exports/{export_id}/downloads",
		"/v1/persons/{id}/rename",
		"/v1/persons/{id}/split",
		"/v1/persons/{id}/merge",
		"/v1/persons/{id}/takedown",
		"/v1/persons/{id}/sync":
		return "POST"
	case "/v1/persons/{id}/activity",
		"/v1/persons/{id}/summary",
		"/v1/persons/{id}/projects",
		"/v1/persons/{id}/coverage",
		"/v1/persons/{id}/counts",
		"/v1/jobs",
		"/v1/jobs/{id}":
		return "GET"
	default:
		return ""
	}
}

type activityEntry struct {
	EventID    uuid.UUID `json:"event_id"`
	Kind       string    `json:"kind"`
	Role       string    `json:"role"`
	OccurredAt time.Time `json:"occurred_at"`
	Project    string    `json:"project"`
	Title      string    `json:"title"`
	URL        string    `json:"url"`
}

type coverageEntry struct {
	ForgeInstanceID uuid.UUID `json:"forge_instance_id"`
	Source          string    `json:"source"`
	From            time.Time `json:"from"`
	To              time.Time `json:"to"`
	Status          string    `json:"status"`
	GapReason       string    `json:"gap_reason,omitempty"`
	Scope           string    `json:"scope"`
	RecordedAt      time.Time `json:"recorded_at"`
}

type countEntry struct {
	ForgeInstanceID uuid.UUID `json:"forge_instance_id"`
	Date            time.Time `json:"date"`
	Metric          string    `json:"metric"`
	Kind            string    `json:"kind,omitempty"`
	Value           int64     `json:"value"`
	ObservedAt      time.Time `json:"observed_at"`
}

func coverageHandler(s apiStore, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		personID, from, to, ok := requestedPersonRange(w, r, logger)
		if !ok {
			return
		}
		if _, ok := requirePerson(w, r, s, logger, personID); !ok {
			return
		}
		intervals, err := s.CoverageForPerson(r.Context(), personID, from, to)
		if err != nil {
			logger.ErrorContext(r.Context(), "read person coverage", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
			writeError(w, r, logger, http.StatusInternalServerError, "failed to read coverage")
			return
		}
		response := make([]coverageEntry, 0, len(intervals))
		for _, interval := range intervals {
			response = append(response, coverageEntry{
				ForgeInstanceID: interval.ForgeInstanceID, Source: interval.SourceKey,
				From: interval.StartsAt, To: interval.EndsAt, Status: interval.Status,
				GapReason: interval.GapReason, Scope: interval.CoverageScope,
				RecordedAt: interval.RecordedAt,
			})
		}
		writeJSON(w, r, logger, response)
	}
}

func countsHandler(s apiStore, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		personID, from, to, ok := requestedPersonRange(w, r, logger)
		if !ok {
			return
		}
		if _, ok := requirePerson(w, r, s, logger, personID); !ok {
			return
		}
		counts, err := s.ContributionCounts(r.Context(), personID, from, to)
		if err != nil {
			logger.ErrorContext(r.Context(), "read person contribution counts", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
			writeError(w, r, logger, http.StatusInternalServerError, "failed to read contribution counts")
			return
		}
		response := make([]countEntry, 0, len(counts))
		for _, count := range counts {
			response = append(response, countEntry{
				ForgeInstanceID: count.ForgeInstanceID, Date: count.ActivityDate,
				Metric: count.Metric, Kind: count.Kind, Value: count.Value,
				ObservedAt: count.ObservedAt,
			})
		}
		writeJSON(w, r, logger, response)
	}
}

func requirePerson(w http.ResponseWriter, r *http.Request, s apiStore, logger apiLogger, personID uuid.UUID) (store.APIPerson, bool) {
	person, err := s.APIPersonByID(r.Context(), personID)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, r, logger, http.StatusNotFound, "person not found")
		return store.APIPerson{}, false
	}
	if err != nil {
		logger.ErrorContext(r.Context(), "check API person", "request_id", r.Header.Get("X-Request-ID"), "person_id", personID, "err", err)
		writeError(w, r, logger, http.StatusInternalServerError, "failed to read person")
		return store.APIPerson{}, false
	}
	return person, true
}

func requestedPersonRange(w http.ResponseWriter, r *http.Request, logger *slog.Logger) (uuid.UUID, time.Time, time.Time, bool) {
	if !allowQueryKeys(w, r, logger, "from", "to") {
		return uuid.Nil, time.Time{}, time.Time{}, false
	}
	personID, ok := requestedPersonID(w, r, logger)
	if !ok {
		return uuid.Nil, time.Time{}, time.Time{}, false
	}
	from, to, ok := requestedTimeRange(w, r, logger, true)
	if !ok {
		return uuid.Nil, time.Time{}, time.Time{}, false
	}
	return personID, from, to, true
}

func writeJSON(w http.ResponseWriter, r *http.Request, logger apiLogger, value any) {
	writeResponse(w, r, logger, value, nil)
}

func writeResponse(w http.ResponseWriter, r *http.Request, logger apiLogger, value any, page *pageMetadata) {
	writeResponseStatus(w, r, logger, http.StatusOK, value, page)
}

func writeResponseStatus(w http.ResponseWriter, r *http.Request, logger apiLogger, status int, value any, page *pageMetadata) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(struct {
		Data any           `json:"data"`
		Page *pageMetadata `json:"page,omitempty"`
	}{Data: value, Page: page}); err != nil {
		logger.ErrorContext(r.Context(), "write JSON response", "request_id", r.Header.Get("X-Request-ID"), "err", err)
	}
}

func writeError(w http.ResponseWriter, r *http.Request, logger apiLogger, status int, message string) {
	if status == http.StatusInternalServerError && errors.Is(r.Context().Err(), context.DeadlineExceeded) {
		status, message = http.StatusServiceUnavailable, "request took too long"
	}
	code := "internal_error"
	switch status {
	case http.StatusBadRequest:
		code = "invalid_request"
	case http.StatusUnauthorized:
		code = "unauthorized"
	case http.StatusForbidden:
		code = "forbidden"
	case http.StatusNotFound:
		code = "not_found"
	case http.StatusConflict:
		code = "conflict"
	case http.StatusRequestEntityTooLarge:
		code = "request_too_large"
	case http.StatusUnsupportedMediaType:
		code = "unsupported_media_type"
	case http.StatusMethodNotAllowed:
		code = "method_not_allowed"
	case http.StatusTooManyRequests:
		code = "rate_limited"
	case http.StatusServiceUnavailable:
		code = "unavailable"
	}
	writeAuthError(w, logger, r.Header.Get("X-Request-ID"), status, code, message)
}

type handlerTracker struct {
	handler http.Handler

	mu           sync.Mutex
	active       sync.WaitGroup
	shuttingDown bool
}

func (t *handlerTracker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.mu.Lock()
	if t.shuttingDown {
		t.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	t.active.Add(1)
	t.mu.Unlock()

	defer t.active.Done()
	t.handler.ServeHTTP(w, r)
}

func (t *handlerTracker) stop() {
	t.mu.Lock()
	t.shuttingDown = true
	t.mu.Unlock()
}

func (t *handlerTracker) wait() {
	t.active.Wait()
}

// Run serves handler until ctx is canceled or the server encounters an error.
func Run(ctx context.Context, addr string, handler http.Handler, logger *slog.Logger) error {
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return runServer(ctx, httpServer, shutdownTimeout, logger, httpServer.ListenAndServe)
}

func runServer(ctx context.Context, httpServer *http.Server, gracePeriod time.Duration, logger *slog.Logger, serve func() error) error {
	tracker := &handlerTracker{handler: httpServer.Handler}
	if tracker.handler == nil {
		tracker.handler = http.DefaultServeMux
	}
	httpServer.Handler = tracker

	errc := make(chan error, 1)
	go func() {
		logger.InfoContext(ctx, "HTTP server listening", "addr", httpServer.Addr)
		errc <- serve()
	}()

	select {
	case err := <-errc:
		tracker.stop()
		closeErr := httpServer.Close()
		tracker.wait()
		if closeErr != nil {
			return errors.Join(err, closeErr)
		}
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		// Stop admissions before Shutdown so Wait cannot race with a new Add.
		tracker.stop()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), gracePeriod)
		defer cancel()
		shutdownErr := httpServer.Shutdown(shutdownCtx)
		if shutdownErr != nil {
			if err := httpServer.Close(); err != nil {
				shutdownErr = errors.Join(shutdownErr, err)
			}
		}
		// Server.Close does not wait for handlers.
		tracker.wait()
		err := <-errc
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return shutdownErr
		}
		if shutdownErr != nil {
			return errors.Join(shutdownErr, err)
		}
		return err
	}
}
