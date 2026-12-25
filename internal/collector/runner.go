// SPDX-License-Identifier: Apache-2.0

// Package collector coordinates durable collection and normalization work.
package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/normalizer"
	"github.com/project-uatu/backend/internal/store"
)

const (
	defaultPageSize              = 100
	permanentNormalizationReason = "normalization failed permanently"
)

type identityNormalizationWork interface {
	ClaimIdentityNormalizationJob(context.Context, string, time.Duration) (store.NormalizationClaim, bool, error)
}

type durableWork interface {
	ClaimCollectionJobForSources(context.Context, string, time.Duration, []string) (store.JobClaim, bool, error)
	RenewCollectionLease(context.Context, store.JobClaim, time.Duration) error
	PersistCollectionPage(context.Context, store.JobClaim, event.Page, event.FetchReport, bool, int, uuid.UUID) (bool, error)
	DeferCollectionJob(context.Context, store.JobClaim, time.Time) error
	RetryCollectionJob(context.Context, store.JobClaim, error, time.Time, store.RetryOptions) error
	FailCollectionJob(context.Context, store.JobClaim, string) error
	ReleaseCollectionJob(context.Context, store.JobClaim) error
	ClaimNormalizationJob(context.Context, string, int, time.Duration) (store.NormalizationClaim, bool, error)
	RenewNormalizationLease(context.Context, store.NormalizationClaim, time.Duration) error
	CompleteNormalization(context.Context, store.NormalizationClaim, []event.Action) error
	RetryNormalizationJob(context.Context, store.NormalizationClaim, error, time.Time) error
	FailNormalizationJob(context.Context, store.NormalizationClaim, string) error
	ReserveRateLimit(context.Context, string, store.JobClaim, time.Duration) (store.QuotaReservation, error)
	ReleaseRateLimit(context.Context, uuid.UUID) error
}

// Connector fetches one bounded page for a source.
type Connector interface {
	Source() event.Source
	QuotaBucket() string
	FetchPage(context.Context, event.PageRequest) (event.Page, event.FetchReport, error)
}

// Normalizer transforms one committed raw event into normalized actions.
type Normalizer interface {
	Normalize(event.RawEvent) ([]event.Action, error)
}

// RunnerOptions configures one collector worker.
type RunnerOptions struct {
	Owner             string
	LeaseDuration     time.Duration
	PollInterval      time.Duration
	PageSize          int
	NormalizerVersion int
}

// Runner processes durable collection and normalization work.
type Runner struct {
	store      durableWork
	connectors map[event.Source]Connector
	normalizer Normalizer
	logger     *slog.Logger
	options    RunnerOptions

	claimRotation atomic.Uint32
}

// ErrInvalidConnectorPage indicates a connector violated the bounded page contract.
var ErrInvalidConnectorPage = errors.New("invalid connector page")

// NewRunner constructs a worker with its source connectors and normalizer.
func NewRunner(s durableWork, connectors []Connector, transformer Normalizer, logger *slog.Logger, options RunnerOptions) (*Runner, error) {
	if s == nil || transformer == nil {
		return nil, errors.New("collector runner requires a store and normalizer")
	}
	if options.Owner == "" {
		return nil, errors.New("collector runner owner is required")
	}
	if options.LeaseDuration == 0 {
		options.LeaseDuration = 2 * time.Minute
	}
	if options.PollInterval == 0 {
		options.PollInterval = 5 * time.Second
	}
	if options.PageSize == 0 {
		options.PageSize = defaultPageSize
	}
	if options.NormalizerVersion == 0 {
		options.NormalizerVersion = 1
	}
	if options.LeaseDuration < 3*time.Millisecond || options.PollInterval <= 0 ||
		options.PageSize < 1 || options.PageSize > 500 || options.NormalizerVersion < 1 {
		return nil, errors.New("collector runner options must be positive and page size must not exceed 500")
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(discardWriter{}, nil))
	}
	registry := make(map[event.Source]Connector, len(connectors))
	for _, connector := range connectors {
		if connector == nil || connector.Source() == "" {
			return nil, errors.New("collector connector requires a source")
		}
		if _, exists := registry[connector.Source()]; exists {
			return nil, fmt.Errorf("duplicate collector connector for %q", connector.Source())
		}
		registry[connector.Source()] = connector
	}
	return &Runner{
		store: s, connectors: registry, normalizer: transformer,
		logger: logger, options: options,
	}, nil
}

// claimVersions lists the normalizer versions this worker may claim, starting
// with a rotating one so no version starves another.
func (r *Runner) claimVersions() []int {
	versions := []int{r.options.NormalizerVersion}
	for _, connector := range r.connectors {
		versioned, ok := connector.(interface{ NormalizerVersion() int })
		if ok && !slices.Contains(versions, versioned.NormalizerVersion()) {
			versions = append(versions, versioned.NormalizerVersion())
		}
	}
	slices.Sort(versions)
	start := int(r.claimRotation.Add(1)) % len(versions)
	return append(versions[start:], versions[:start]...)
}

// pageVersion returns the normalization version for pages from one connector.
func (r *Runner) pageVersion(connector Connector) int {
	if versioned, ok := connector.(interface{ NormalizerVersion() int }); ok {
		return versioned.NormalizerVersion()
	}
	return r.options.NormalizerVersion
}

// sources lists the sources this worker has connectors for.
func (r *Runner) sources() []string {
	sources := make([]string, 0, len(r.connectors))
	for source := range r.connectors {
		sources = append(sources, string(source))
	}
	slices.Sort(sources)
	return sources
}

// RunOnce processes one normalization item or one complete source scan.
func (r *Runner) RunOnce(ctx context.Context) (bool, error) {
	for _, version := range r.claimVersions() {
		normalization, found, err := r.store.ClaimNormalizationJob(
			ctx, r.options.Owner, version, r.options.LeaseDuration)
		if err != nil {
			return false, fmt.Errorf("claim normalization work: %w", err)
		}
		if found {
			return true, r.processNormalization(ctx, normalization)
		}
	}
	if work, ok := r.store.(identityNormalizationWork); ok {
		normalization, found, err := work.ClaimIdentityNormalizationJob(ctx, r.options.Owner, r.options.LeaseDuration)
		if err != nil {
			return false, fmt.Errorf("claim identity normalization job: %w", err)
		}
		if found {
			return true, r.processNormalization(ctx, normalization)
		}
	}
	claim, found, err := r.store.ClaimCollectionJobForSources(ctx, r.options.Owner, r.options.LeaseDuration, r.sources())
	if err != nil {
		return false, fmt.Errorf("claim collection work: %w", err)
	}
	if !found {
		return false, nil
	}
	return true, r.processCollection(ctx, claim)
}

// Drain processes due work until the store has no immediately available jobs.
func (r *Runner) Drain(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		worked, err := r.RunOnce(ctx)
		if err != nil {
			return err
		}
		if !worked {
			return nil
		}
	}
}

// Run polls for durable work until the context is canceled. A failed poll,
// such as a database outage, is logged and retried after the poll interval so
// the worker recovers without a restart; leases protect interrupted work.
func (r *Runner) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.options.PollInterval)
	defer ticker.Stop()
	for {
		worked, err := r.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return errors.Join(err, ctx.Err())
			}
			r.logger.ErrorContext(ctx, "collection poll failed; retrying", "err", safeFetchFailure(err))
			worked = false
		}
		if worked {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (r *Runner) processCollection(ctx context.Context, claim store.JobClaim) error {
	source := event.Source(claim.SourceKey)
	connector, ok := r.connectors[source]
	if !ok {
		return r.store.FailCollectionJob(ctx, claim, "no connector registered for source")
	}
	for {
		if err := ctx.Err(); err != nil {
			return r.releaseCanceledJob(ctx, claim, err)
		}
		if err := r.store.RenewCollectionLease(ctx, claim, r.options.LeaseDuration); err != nil {
			return fmt.Errorf("renew collection lease before page: %w", err)
		}
		request := event.PageRequest{
			PersonID: claim.PersonID, ForgeInstanceID: claim.ForgeInstanceID,
			Source: source, ScanMode: claim.ScanMode,
			IdentityKeys: claim.IdentityKeys, OnboardingLogin: claim.OnboardingLogin, Window: claim.Window,
			Cursor: claim.Cursor, PageSize: r.options.PageSize,
			AccountNodeID: claim.AccountNodeID, CurrentLogin: claim.CurrentAccountLogin,
			KnownRepositories: claim.KnownRepositories, CursorFailures: claim.CursorFailures,
			CursorFailedFetches: claim.CursorFailedFetches,
			LastAttempt:         claim.Attempts >= claim.MaxAttempts,
		}
		pageVersion := r.pageVersion(connector)
		bucket := connector.QuotaBucket()
		if dynamicQuota, ok := connector.(interface {
			QuotaBucketFor(event.PageRequest) string
		}); ok {
			bucket = dynamicQuota.QuotaBucketFor(request)
		}
		if err := request.Validate(); err != nil {
			return r.store.FailCollectionJob(ctx, claim, "invalid collection request")
		}
		var reservationID uuid.UUID
		if bucket != "" {
			reservation, err := r.store.ReserveRateLimit(ctx, bucket, claim, r.options.LeaseDuration)
			if err != nil {
				return fmt.Errorf("reserve upstream quota: %w", err)
			}
			if !reservation.Granted {
				retryAt := time.Now().UTC().Add(r.options.PollInterval)
				if reservation.ResetAt != nil && reservation.ResetAt.After(retryAt) {
					retryAt = *reservation.ResetAt
				}
				return r.store.DeferCollectionJob(ctx, claim, retryAt)
			}
			reservationID = reservation.ID
		}
		page, report, fetchErr := r.fetchPage(ctx, connector, request, claim)
		if fetchErr == nil && page.ResolvedAccount != nil && claim.ScanMode == "backfill" && claim.Window.From.IsZero() {
			claim.Window.From = page.ResolvedAccount.CreatedAt.UTC()
		}
		for _, skip := range report.Skips {
			// Repository names are logged for operators only; coverage gaps
			// and stored reports never carry them.
			r.logger.WarnContext(ctx, "commit scan skipped part of a repository",
				"source", source, "job_id", claim.ID, "repository", skip.Repository,
				"action", skip.Action, "http_status", skip.Status,
				"from", skip.Window.From, "to", skip.Window.To)
		}
		report = sanitizeFetchReport(report)
		report.Requests++
		report.Pages++
		if report.RateLimitBucket != "" && bucket != "" && report.RateLimitBucket != bucket {
			fetchErr = errors.Join(fetchErr, fmt.Errorf("%w: unexpected rate-limit bucket", ErrInvalidConnectorPage))
		}
		if bucket != "" {
			report.RateLimitBucket = bucket
		}
		if fetchErr != nil {
			report.Errors = append(report.Errors, safeFetchFailure(fetchErr))
			if errors.Is(fetchErr, ErrInvalidConnectorPage) {
				report.Errors = append(report.Errors, "connector returned an invalid page")
				persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				_, persistErr := r.store.PersistCollectionPage(
					persistCtx, claim, page, report, false, pageVersion, reservationID)
				cancel()
				if persistErr != nil {
					fetchErr = errors.Join(fetchErr, fmt.Errorf("persist invalid page report: %w", persistErr))
					if reservationID != uuid.Nil {
						releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
						err := r.store.ReleaseRateLimit(releaseCtx, reservationID)
						releaseCancel()
						if err != nil {
							return errors.Join(fetchErr, fmt.Errorf("settle quota after invalid page: %w", err))
						}
					}
				}
				failCtx, failCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				failErr := r.store.FailCollectionJob(failCtx, claim, "connector returned an invalid page")
				failCancel()
				return errors.Join(fetchErr, failErr)
			}
			persistCtx := ctx
			cancel := func() {}
			if ctx.Err() != nil {
				persistCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			}
			_, persistErr := r.store.PersistCollectionPage(
				persistCtx, claim, page, report, false, pageVersion, reservationID)
			cancel()
			if persistErr != nil && reservationID != uuid.Nil {
				releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				releaseErr := r.store.ReleaseRateLimit(releaseCtx, reservationID)
				releaseCancel()
				if releaseErr != nil {
					persistErr = errors.Join(persistErr, fmt.Errorf("settle quota reservation: %w", releaseErr))
				}
			}
			if persistErr != nil {
				persistErr = fmt.Errorf("persist partial collection page: %w", persistErr)
			}
			if cancelCause := ctx.Err(); cancelCause != nil {
				return r.releaseCanceledJob(ctx, claim, errors.Join(fetchErr, cancelCause, persistErr))
			}
			if persistErr != nil {
				return errors.Join(persistErr, fetchErr)
			}
			retryAt := nextRetry(claim.Attempts)
			retry := store.RetryOptions{ServerFailure: report.ServerFailure}
			if report.RateLimitRemaining != nil && *report.RateLimitRemaining == 0 &&
				report.RateLimitResetAt != nil && report.RateLimitResetAt.After(retryAt) {
				retryAt, retry.RateLimited = *report.RateLimitResetAt, true
			}
			retryErr := r.store.RetryCollectionJob(ctx, claim, sanitizeFetchError(fetchErr), retryAt, retry)
			if retryErr != nil {
				return errors.Join(fetchErr, retryErr)
			}
			return nil
		}
		done, err := r.store.PersistCollectionPage(
			ctx, claim, page, report, true, pageVersion, reservationID)
		if err != nil {
			var cleanupErr error
			if reservationID != uuid.Nil {
				releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				releaseErr := r.store.ReleaseRateLimit(releaseCtx, reservationID)
				cancel()
				if releaseErr != nil {
					cleanupErr = fmt.Errorf("settle quota reservation: %w", releaseErr)
				}
			}
			if errors.Is(err, store.ErrIdentityConflict) {
				failCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				failErr := r.store.FailCollectionJob(
					failCtx, claim, "resolved GitHub account is assigned to another person")
				cancel()
				if cleanupErr != nil || failErr != nil {
					return errors.Join(fmt.Errorf("persist collection page: %w", err), cleanupErr, failErr)
				}
				return nil
			}
			if cleanupErr != nil {
				return errors.Join(fmt.Errorf("persist collection page: %w", err), cleanupErr)
			}
			return fmt.Errorf("persist collection page: %w", err)
		}
		if done {
			r.logger.InfoContext(ctx, "collection job completed", "source", source, "job_id", claim.ID)
			return nil
		}
		claim.Cursor = page.NextCursor
		claim.CursorFailures, claim.CursorFailedFetches = 0, 0
	}
}

func (r *Runner) fetchPage(ctx context.Context, connector Connector, request event.PageRequest, claim store.JobClaim) (event.Page, event.FetchReport, error) {
	if err := request.Validate(); err != nil {
		return event.Page{}, event.FetchReport{}, fmt.Errorf("%w: %v", ErrInvalidConnectorPage, err)
	}
	fetchCtx, cancel := context.WithCancel(ctx)
	heartbeatErrors := make(chan error, 1)
	var heartbeat sync.WaitGroup
	heartbeat.Go(func() {
		ticker := time.NewTicker(leaseHeartbeatInterval(r.options.LeaseDuration))
		defer ticker.Stop()
		for {
			select {
			case <-fetchCtx.Done():
				return
			case <-ticker.C:
				if err := r.store.RenewCollectionLease(fetchCtx, claim, r.options.LeaseDuration); err != nil {
					if errors.Is(err, context.Canceled) && fetchCtx.Err() != nil {
						return
					}
					select {
					case heartbeatErrors <- err:
					default:
					}
					cancel()
					return
				}
			}
		}
	})
	page, report, fetchErr := connector.FetchPage(fetchCtx, request)
	fetchErr = sanitizeFetchError(fetchErr)
	cancel()
	heartbeat.Wait()

	var pageErr error
	switch {
	case len(page.Events) > request.PageSize:
		page.Events = validatedEvents(page.Events[:request.PageSize], request)
		pageErr = fmt.Errorf("%w: connector returned more events than the requested page size", ErrInvalidConnectorPage)
	case fetchErr != nil:
		page.Events = validatedEvents(page.Events, request)
	case !page.Done && (page.NextCursor == "" || page.NextCursor == request.Cursor):
		page.Events = validatedEvents(page.Events, request)
		pageErr = fmt.Errorf("%w: connector page did not advance its cursor", ErrInvalidConnectorPage)
	default:
		validated := validatedEvents(page.Events, request)
		if len(validated) != len(page.Events) {
			page.Events = validated
			pageErr = fmt.Errorf("%w: invalid source event", ErrInvalidConnectorPage)
		}
	}

	var heartbeatErr error
	select {
	case heartbeatErr = <-heartbeatErrors:
		heartbeatErr = fmt.Errorf("maintain collection lease: %w", heartbeatErr)
	default:
	}
	return page, report, errors.Join(fetchErr, pageErr, heartbeatErr)
}

func validatedEvents(events []event.RawEvent, request event.PageRequest) []event.RawEvent {
	validated := make([]event.RawEvent, 0, len(events))
	for _, raw := range events {
		if raw.Source != request.Source || raw.Validate(request.ForgeInstanceID) != nil {
			continue
		}
		validated = append(validated, raw)
	}
	return validated
}

func (r *Runner) processNormalization(ctx context.Context, claim store.NormalizationClaim) error {
	normalizationCtx, cancel := context.WithCancel(ctx)
	heartbeatErrors := make(chan error, 1)
	var heartbeat sync.WaitGroup
	heartbeat.Go(func() {
		ticker := time.NewTicker(leaseHeartbeatInterval(r.options.LeaseDuration))
		defer ticker.Stop()
		for {
			select {
			case <-normalizationCtx.Done():
				return
			case <-ticker.C:
				if err := r.store.RenewNormalizationLease(normalizationCtx, claim, r.options.LeaseDuration); err != nil {
					if errors.Is(err, context.Canceled) && normalizationCtx.Err() != nil {
						return
					}
					select {
					case heartbeatErrors <- err:
					default:
					}
					cancel()
					return
				}
			}
		}
	})
	actions, normalizeErr := r.normalizer.Normalize(claim.Event)
	normalizeErr = sanitizeFetchError(normalizeErr)
	cancel()
	heartbeat.Wait()
	var heartbeatErr error
	select {
	case heartbeatErr = <-heartbeatErrors:
		heartbeatErr = fmt.Errorf("maintain normalization lease: %w", heartbeatErr)
	default:
	}
	if heartbeatErr != nil {
		if normalizeErr != nil {
			return errors.Join(heartbeatErr, fmt.Errorf("normalize raw event: %w", normalizeErr))
		}
		if errors.Is(heartbeatErr, store.ErrLeaseLost) {
			return heartbeatErr
		}
		retryAt := nextRetry(claim.Attempts)
		if retryErr := r.store.RetryNormalizationJob(ctx, claim, errors.New("normalization lease failed"), retryAt); retryErr != nil {
			return errors.Join(heartbeatErr, retryErr)
		}
		r.logger.ErrorContext(ctx, "normalization lease will retry", "raw_event_id", claim.RawEventID,
			"normalizer_version", claim.NormalizerVersion, "err", safeFetchFailure(heartbeatErr))
		return nil
	}
	if normalizeErr != nil {
		if isPermanentNormalizationError(normalizeErr) {
			return r.failNormalization(ctx, claim, fmt.Errorf("normalize raw event: %w", normalizeErr))
		}
		retryAt := nextRetry(claim.Attempts)
		if retryErr := r.store.RetryNormalizationJob(ctx, claim, errors.New("normalization failed"), retryAt); retryErr != nil {
			return errors.Join(fmt.Errorf("normalize raw event: %w", normalizeErr), retryErr)
		}
		r.logger.ErrorContext(ctx, "normalization will retry", "raw_event_id", claim.RawEventID,
			"normalizer_version", claim.NormalizerVersion, "err", safeFetchFailure(normalizeErr))
		return nil
	}
	if err := r.store.CompleteNormalization(ctx, claim, actions); err != nil {
		if errors.Is(err, store.ErrLeaseLost) {
			return err
		}
		if isPermanentNormalizationError(err) {
			return r.failNormalization(ctx, claim, fmt.Errorf("persist normalized event: %w", err))
		}
		retryAt := nextRetry(claim.Attempts)
		if retryErr := r.store.RetryNormalizationJob(ctx, claim, errors.New("normalization persistence failed"), retryAt); retryErr != nil {
			return errors.Join(fmt.Errorf("persist normalized event: %w", err), retryErr)
		}
		r.logger.ErrorContext(ctx, "normalization persistence will retry",
			"raw_event_id", claim.RawEventID, "err", safeFetchFailure(err))
	}
	return nil
}

func isPermanentNormalizationError(err error) bool {
	return normalizer.IsPermanent(err) &&
		!errors.Is(err, store.ErrLeaseLost) &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)
}

func (r *Runner) failNormalization(ctx context.Context, claim store.NormalizationClaim, cause error) error {
	if err := r.store.FailNormalizationJob(ctx, claim, permanentNormalizationReason); err != nil {
		return errors.Join(cause, err)
	}
	r.logger.ErrorContext(ctx, "normalization failed permanently", "raw_event_id", claim.RawEventID,
		"normalizer_version", claim.NormalizerVersion, "err", safeFetchFailure(cause))
	return nil
}

func (r *Runner) releaseCanceledJob(ctx context.Context, claim store.JobClaim, cause error) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := r.store.ReleaseCollectionJob(cleanupCtx, claim); err != nil {
		return errors.Join(cause, fmt.Errorf("release canceled collection job: %w", err))
	}
	return cause
}

func nextRetry(attempt int) time.Time {
	if attempt < 1 {
		attempt = 1
	}
	exponent := min(attempt-1, 10)
	delay := 5 * time.Second * time.Duration(1<<exponent)
	delay = min(delay, time.Hour)
	jitter := time.Duration(rand.Int64N(delay.Microseconds())) * time.Microsecond
	return time.Now().UTC().Add(delay/2 + jitter)
}

func leaseHeartbeatInterval(lease time.Duration) time.Duration {
	return max(lease/3, time.Millisecond)
}

func safeFetchFailure(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "operation canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "operation timed out"
	default:
		return "upstream or normalization operation failed"
	}
}

// safeFetchError keeps upstream details out of formatted errors while
// retaining the cause for errors.Is and errors.As during recovery.
type safeFetchError struct {
	cause   error
	message string
}

func (e safeFetchError) Error() string { return e.message }
func (e safeFetchError) Unwrap() error { return e.cause }

func sanitizeFetchError(err error) error {
	if err == nil {
		return nil
	}
	return safeFetchError{cause: err, message: safeFetchFailure(err)}
}

func sanitizeFetchReport(report event.FetchReport) event.FetchReport {
	for i := range report.Errors {
		report.Errors[i] = "source reported an error"
	}
	return report
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
