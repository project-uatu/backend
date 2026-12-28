// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	commitpkg "github.com/project-uatu/backend/internal/commit"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

// ErrLeaseLost indicates that a job was reclaimed or its lease expired.
var ErrLeaseLost = errors.New("work lease lost")

// ErrCollectionJobActive indicates a conflicting scan is already queued or running.
var ErrCollectionJobActive = errors.New("collection scan already active")

// ErrIdempotencyConflict indicates an idempotency key is bound to different work.
var ErrIdempotencyConflict = errors.New("idempotency key is already assigned to another job")

// ErrOnboardingTargetUnavailable indicates account resolution has no assigned target login.
var ErrOnboardingTargetUnavailable = errors.New("GitHub account resolution target is unavailable")

// CollectionJob describes durable work for one person and source.
type CollectionJob struct {
	ID              uuid.UUID
	PersonID        uuid.UUID
	ForgeInstanceID uuid.UUID
	SourceKey       string
	Status          string
	ScanMode        string
	OnboardingLogin string
	Window          event.Window
	IdentityKeys    []event.ActorKey
	Cursor          string
	DueAt           time.Time
	Attempts        int
	MaxAttempts     int
	// CursorFailures counts consecutive commit-listing server failures at Cursor.
	CursorFailures int
	// CursorFailedFetches counts all failed fetches at Cursor.
	CursorFailedFetches int
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// CollectionJobInput describes collection work to enqueue.
type CollectionJobInput struct {
	PersonID        uuid.UUID
	ForgeInstanceID uuid.UUID
	SourceKey       string
	ScanMode        string
	OnboardingLogin string
	Window          event.Window
	DueAt           time.Time
	MaxAttempts     int
	IdempotencyKey  string
}

type idempotencyMatchMode uint8

const (
	idempotencyMatchExplicit idempotencyMatchMode = iota
	idempotencyMatchHistoryScope
)

// JobClaim owns a collection job and the sync run for this attempt.
type JobClaim struct {
	CollectionJob
	Owner               string
	Token               uuid.UUID
	LeaseExpiry         time.Time
	SyncRunID           uuid.UUID
	AccountNodeID       string
	CurrentAccountLogin string
	KnownRepositories   []string
}

// NormalizationClaim owns one raw event normalization attempt.
type NormalizationClaim struct {
	RawEventID          uuid.UUID
	NormalizerVersion   int
	Attempts            int
	MaxAttempts         int
	Owner               string
	Token               uuid.UUID
	LeaseExpiry         time.Time
	Event               event.RawEvent
	IdentityOperationID uuid.UUID
}

// QuotaReservation describes a shared upstream request allowance.
type QuotaReservation struct {
	Granted bool
	ResetAt *time.Time
	ID      uuid.UUID
}

// EnqueueCollectionJob creates or coalesces pending work for a source.
func (s *Store) EnqueueCollectionJob(ctx context.Context, input CollectionJobInput) (CollectionJob, error) {
	return s.enqueueCollectionJob(ctx, input, idempotencyMatchExplicit)
}

func (s *Store) enqueueCollectionJob(ctx context.Context, input CollectionJobInput, matchMode idempotencyMatchMode) (job CollectionJob, enqueueErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	windowToSupplied := !input.Window.To.IsZero()
	if input.PersonID == uuid.Nil || input.ForgeInstanceID == uuid.Nil || input.SourceKey == "" {
		return CollectionJob{}, errors.New("collection job requires person, forge instance and source")
	}
	if input.ScanMode == "" {
		input.ScanMode = "backfill"
	}
	// History keyed retries resolve their association before validating newly
	// derived request parameters, which may have changed since the original request.
	var scanModeErr error
	if input.ScanMode != "backfill" && input.ScanMode != "incremental" {
		scanModeErr = fmt.Errorf("invalid collection scan mode %q", input.ScanMode)
	}
	if scanModeErr != nil && (input.IdempotencyKey == "" || matchMode == idempotencyMatchExplicit) {
		return CollectionJob{}, scanModeErr
	}
	if input.Window.To.IsZero() {
		input.Window.To = time.Now().UTC()
	}
	var windowErr error
	if !input.Window.From.IsZero() && !input.Window.From.Before(input.Window.To) {
		windowErr = errors.New("collection window start must be before its end")
	} else if input.ScanMode == "incremental" && input.Window.From.IsZero() {
		windowErr = errors.New("incremental collection requires a window start")
	}
	if windowErr != nil && (input.IdempotencyKey == "" || matchMode == idempotencyMatchExplicit) {
		return CollectionJob{}, windowErr
	}
	if input.MaxAttempts == 0 {
		input.MaxAttempts = 10
	}
	if input.MaxAttempts < 1 {
		return CollectionJob{}, errors.New("collection max attempts must be positive")
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return CollectionJob{}, fmt.Errorf("begin collection enqueue: %w", err)
	}
	defer rollbackTx(ctx, tx, "collection enqueue", &enqueueErr)
	if err := lockAvailablePerson(ctx, tx, input.PersonID); err != nil {
		return CollectionJob{}, err
	}
	if input.IdempotencyKey != "" {
		lockKey := fmt.Sprintf("%s:%s:%d:%s:%d:%s",
			input.PersonID, input.ForgeInstanceID, len(input.SourceKey), input.SourceKey,
			len(input.IdempotencyKey), input.IdempotencyKey)
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lockKey); err != nil {
			return CollectionJob{}, fmt.Errorf("lock collection idempotency key: %w", err)
		}
		existing, found, err := collectionJobForIdempotencyKey(ctx, tx, input)
		if err != nil {
			return CollectionJob{}, err
		}
		if found {
			if !collectionJobMatchesIdempotency(input, existing, matchMode, windowToSupplied) {
				return CollectionJob{}, fmt.Errorf("%w: requested scan mode, onboarding login or window differs", ErrIdempotencyConflict)
			}
			if err := tx.Commit(ctx); err != nil {
				return CollectionJob{}, fmt.Errorf("commit idempotent collection enqueue: %w", err)
			}
			return existing, nil
		}
	}
	if scanModeErr != nil {
		return CollectionJob{}, scanModeErr
	}
	if windowErr != nil {
		return CollectionJob{}, windowErr
	}
	if isAccountSource(input.SourceKey) {
		var accountExists bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM source_accounts
				WHERE forge_instance_id = $1 AND person_id = $2
			)`, input.ForgeInstanceID, input.PersonID).Scan(&accountExists); err != nil {
			return CollectionJob{}, fmt.Errorf("check source account before enqueue: %w", err)
		}
		if !accountExists {
			if input.OnboardingLogin == "" {
				return CollectionJob{}, ErrOnboardingTargetUnavailable
			}
			var targetKeyID uuid.UUID
			err := tx.QueryRow(ctx, `
				SELECT ia.identity_key_id FROM identity_assignments ia
				JOIN identity_keys ik ON ik.id = ia.identity_key_id
				WHERE ia.person_id = $1 AND ik.forge_instance_id = $2
				  AND ik.kind = 'login' AND ik.normalized_value = $3
				FOR UPDATE OF ia, ik`,
				input.PersonID, input.ForgeInstanceID, input.OnboardingLogin).Scan(&targetKeyID)
			if errors.Is(err, pgx.ErrNoRows) {
				return CollectionJob{}, ErrOnboardingTargetUnavailable
			}
			if err != nil {
				return CollectionJob{}, fmt.Errorf("validate onboarding target: %w", err)
			}
		}
	}
	job = CollectionJob{
		ID: uuid.New(), PersonID: input.PersonID, ForgeInstanceID: input.ForgeInstanceID,
		SourceKey: input.SourceKey, ScanMode: input.ScanMode,
		OnboardingLogin: input.OnboardingLogin, Window: input.Window,
		Cursor: "", DueAt: input.DueAt, MaxAttempts: input.MaxAttempts,
	}
	var windowStart *time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO jobs
			(id, person_id, forge_instance_id, source_key, status, due_at, max_attempts, cursor,
			 idempotency_key, scan_mode, onboarding_login, window_start, window_end)
		VALUES ($1, $2, $3, $4, 'queued', COALESCE($5::timestamptz, now()), $6, '', NULLIF($7, ''), $8, $9, $10, $11)
		ON CONFLICT (person_id, forge_instance_id, source_key)
			WHERE status IN ('queued', 'running')
		DO UPDATE SET due_at = LEAST(jobs.due_at, EXCLUDED.due_at),
		              idempotency_key = COALESCE(jobs.idempotency_key, EXCLUDED.idempotency_key),
		              onboarding_login = COALESCE(NULLIF(jobs.onboarding_login, ''), EXCLUDED.onboarding_login),
		              updated_at = now()
		WHERE jobs.scan_mode = EXCLUDED.scan_mode
		  AND jobs.window_start IS NOT DISTINCT FROM EXCLUDED.window_start
		  AND jobs.window_end = EXCLUDED.window_end
		RETURNING id, scan_mode, onboarding_login, window_start, window_end, cursor, due_at, attempts, max_attempts`,
		job.ID, input.PersonID, input.ForgeInstanceID, input.SourceKey, nullableTime(input.DueAt),
		input.MaxAttempts, input.IdempotencyKey, input.ScanMode, input.OnboardingLogin,
		nullableTime(input.Window.From),
		input.Window.To.UTC()).Scan(&job.ID, &job.ScanMode, &job.OnboardingLogin,
		&windowStart, &job.Window.To, &job.Cursor, &job.DueAt, &job.Attempts, &job.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return CollectionJob{}, fmt.Errorf("%w: requested scan window or mode differs from active work", ErrCollectionJobActive)
	}
	if err != nil {
		return CollectionJob{}, fmt.Errorf("enqueue collection job: %w", err)
	}
	if input.IdempotencyKey != "" {
		_, err = tx.Exec(ctx, `
			INSERT INTO job_idempotency_keys
				(person_id, forge_instance_id, source_key, idempotency_key, job_id)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (person_id, forge_instance_id, source_key, idempotency_key)
			DO NOTHING`,
			input.PersonID, input.ForgeInstanceID, input.SourceKey, input.IdempotencyKey, job.ID)
		if err != nil {
			return CollectionJob{}, fmt.Errorf("associate collection idempotency key: %w", err)
		}
		var associatedJobID uuid.UUID
		err := tx.QueryRow(ctx, `
			SELECT job_id FROM job_idempotency_keys
			WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3
			  AND idempotency_key = $4`,
			input.PersonID, input.ForgeInstanceID, input.SourceKey, input.IdempotencyKey).
			Scan(&associatedJobID)
		if err != nil {
			return CollectionJob{}, fmt.Errorf("load collection idempotency association: %w", err)
		}
		if associatedJobID != job.ID {
			return CollectionJob{}, fmt.Errorf("%w: idempotency key is associated with another job", ErrIdempotencyConflict)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return CollectionJob{}, fmt.Errorf("commit collection enqueue: %w", err)
	}
	if windowStart != nil {
		job.Window.From = windowStart.UTC()
	}
	job.Window.To = job.Window.To.UTC()
	job.DueAt = job.DueAt.UTC()
	return job, nil
}

// EnqueueHistory chooses an initial backfill or a seven-day-overlap
// incremental scan from the completed checkpoint.
func (s *Store) EnqueueHistory(ctx context.Context, personID, forgeInstanceID uuid.UUID) (CollectionJob, error) {
	input, err := s.historyInput(ctx, personID, forgeInstanceID, "")
	if err != nil {
		return CollectionJob{}, err
	}
	return s.EnqueueCollectionJob(ctx, input)
}

// EnqueueHistoryWithKey enqueues or coalesces a GitHub sync and binds
// the idempotency key to the resulting durable job.
func (s *Store) EnqueueHistoryWithKey(ctx context.Context, personID, forgeInstanceID uuid.UUID, idempotencyKey string) (CollectionJob, error) {
	if idempotencyKey == "" || len(idempotencyKey) > 200 {
		return CollectionJob{}, errors.New("idempotency key must contain 1 to 200 bytes")
	}
	input, err := s.historyInput(ctx, personID, forgeInstanceID, idempotencyKey)
	if err != nil {
		return CollectionJob{}, err
	}
	job, err := s.enqueueCollectionJob(ctx, input, idempotencyMatchHistoryScope)
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, ErrCollectionJobActive) {
		return CollectionJob{}, err
	}
	return s.bindIdempotencyKeyToActiveJob(ctx, input)
}

func (s *Store) historyInput(ctx context.Context, personID, forgeInstanceID uuid.UUID, idempotencyKey string) (CollectionJobInput, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if personID == uuid.Nil || forgeInstanceID == uuid.Nil {
		return CollectionJobInput{}, errors.New("history enqueue requires person and forge")
	}
	profile, err := profileForForge(ctx, s.db, forgeInstanceID)
	if err != nil {
		return CollectionJobInput{}, err
	}
	input := CollectionJobInput{
		PersonID: personID, ForgeInstanceID: forgeInstanceID,
		SourceKey: profile.Key, ScanMode: "backfill",
		IdempotencyKey: idempotencyKey,
	}
	var accountCreatedAt *time.Time
	err = s.db.QueryRow(ctx, `
		SELECT account_created_at FROM source_accounts
		WHERE forge_instance_id = $1 AND person_id = $2`,
		forgeInstanceID, personID).Scan(&accountCreatedAt)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return CollectionJobInput{}, fmt.Errorf("load source account creation time: %w", err)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		err = s.db.QueryRow(ctx, `
			SELECT onboarding_login FROM jobs
			WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3
			  AND onboarding_login <> ''
			ORDER BY created_at, id
			LIMIT 1`,
			personID, forgeInstanceID, profile.Key).Scan(&input.OnboardingLogin)
		if errors.Is(err, pgx.ErrNoRows) {
			return CollectionJobInput{}, ErrOnboardingTargetUnavailable
		}
		if err != nil {
			return CollectionJobInput{}, fmt.Errorf("load onboarding target: %w", err)
		}
	}
	if accountCreatedAt != nil && !accountCreatedAt.IsZero() {
		input.Window.From = accountCreatedAt.UTC()
	}
	var backfillComplete bool
	var completedThrough *time.Time
	err = s.db.QueryRow(ctx, `
		SELECT backfill_complete, completed_through
		FROM checkpoints
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3`,
		personID, forgeInstanceID, profile.Key).Scan(&backfillComplete, &completedThrough)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return CollectionJobInput{}, fmt.Errorf("load history checkpoint: %w", err)
	case backfillComplete && completedThrough != nil:
		input.ScanMode = "incremental"
		input.Window.From = completedThrough.Add(-7 * 24 * time.Hour).UTC()
	default:
	}
	input.Window.To = time.Now().UTC()
	return input, nil
}

func (s *Store) bindIdempotencyKeyToActiveJob(ctx context.Context, input CollectionJobInput) (job CollectionJob, bindErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	personID, forgeInstanceID, sourceKey, key := input.PersonID, input.ForgeInstanceID, input.SourceKey, input.IdempotencyKey
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return CollectionJob{}, fmt.Errorf("begin active job idempotency binding: %w", err)
	}
	defer rollbackTx(ctx, tx, "active job idempotency binding", &bindErr)
	if err := lockAvailablePerson(ctx, tx, input.PersonID); err != nil {
		return CollectionJob{}, err
	}
	lockKey := fmt.Sprintf("%s:%s:%d:%s:%d:%s",
		personID, forgeInstanceID, len(sourceKey), sourceKey, len(key), key)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lockKey); err != nil {
		return CollectionJob{}, fmt.Errorf("lock active job idempotency key: %w", err)
	}
	var existingID uuid.UUID
	err = tx.QueryRow(ctx, `
		SELECT job_id FROM job_idempotency_keys
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3
		  AND idempotency_key = $4`,
		personID, forgeInstanceID, sourceKey, key).Scan(&existingID)
	if err == nil {
		job, err = collectionJobByID(ctx, tx, existingID)
		if err != nil {
			return CollectionJob{}, err
		}
		if !collectionJobMatchesStableRequest(input, job) {
			return CollectionJob{}, fmt.Errorf("%w: idempotency key is associated with different work", ErrIdempotencyConflict)
		}
		if err := tx.Commit(ctx); err != nil {
			return CollectionJob{}, fmt.Errorf("commit existing job idempotency binding: %w", err)
		}
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return CollectionJob{}, fmt.Errorf("check active job idempotency key: %w", err)
	}
	job, err = activeCollectionJob(ctx, tx, personID, forgeInstanceID, sourceKey)
	if err != nil {
		return CollectionJob{}, err
	}
	if !collectionJobMatchesStableRequest(input, job) {
		return CollectionJob{}, fmt.Errorf("%w: requested scan window or mode differs from active work", ErrCollectionJobActive)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO job_idempotency_keys
			(person_id, forge_instance_id, source_key, idempotency_key, job_id)
		VALUES ($1, $2, $3, $4, $5)`,
		personID, forgeInstanceID, sourceKey, key, job.ID)
	if err != nil {
		return CollectionJob{}, fmt.Errorf("bind idempotency key to active job: %w", err)
	}
	_, err = tx.Exec(ctx, `
		UPDATE jobs SET idempotency_key = COALESCE(idempotency_key, $2)
		WHERE id = $1`, job.ID, key)
	if err != nil {
		return CollectionJob{}, fmt.Errorf("update active job idempotency key: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return CollectionJob{}, fmt.Errorf("commit active job idempotency binding: %w", err)
	}
	return job, nil
}

func activeCollectionJob(ctx context.Context, tx pgx.Tx, personID, forgeInstanceID uuid.UUID, source string) (CollectionJob, error) {
	var job CollectionJob
	var windowStart *time.Time
	err := tx.QueryRow(ctx, `
		SELECT id, person_id, forge_instance_id, source_key, scan_mode, onboarding_login, window_start,
		       window_end, cursor, due_at, attempts, max_attempts
		FROM jobs WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3
		  AND status IN ('queued', 'running')
		FOR UPDATE`, personID, forgeInstanceID, source).Scan(
		&job.ID, &job.PersonID, &job.ForgeInstanceID, &job.SourceKey, &job.ScanMode,
		&job.OnboardingLogin, &windowStart, &job.Window.To, &job.Cursor, &job.DueAt,
		&job.Attempts, &job.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return CollectionJob{}, fmt.Errorf("%w: no active GitHub history job", ErrCollectionJobActive)
	}
	if err != nil {
		return CollectionJob{}, fmt.Errorf("load active collection job: %w", err)
	}
	if windowStart != nil {
		job.Window.From = windowStart.UTC()
	}
	job.Window.To, job.DueAt = job.Window.To.UTC(), job.DueAt.UTC()
	return job, nil
}

func collectionJobByID(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) (CollectionJob, error) {
	var job CollectionJob
	var windowStart *time.Time
	err := tx.QueryRow(ctx, `
		SELECT id, person_id, forge_instance_id, source_key, scan_mode, onboarding_login, window_start,
		       window_end, cursor, due_at, attempts, max_attempts
		FROM jobs WHERE id = $1`, jobID).Scan(
		&job.ID, &job.PersonID, &job.ForgeInstanceID, &job.SourceKey, &job.ScanMode,
		&job.OnboardingLogin, &windowStart, &job.Window.To, &job.Cursor, &job.DueAt,
		&job.Attempts, &job.MaxAttempts)
	if err != nil {
		return CollectionJob{}, fmt.Errorf("load collection job %s: %w", jobID, err)
	}
	if windowStart != nil {
		job.Window.From = windowStart.UTC()
	}
	job.Window.To, job.DueAt = job.Window.To.UTC(), job.DueAt.UTC()
	return job, nil
}

func collectionJobMatchesIdempotency(input CollectionJobInput, job CollectionJob, matchMode idempotencyMatchMode, windowToSupplied bool) bool {
	if !collectionJobScopeMatches(input, job) {
		return false
	}
	// History parameters are derived again from the current checkpoint, so an
	// existing key is matched by its durable scope alone.
	if matchMode == idempotencyMatchHistoryScope {
		return true
	}
	if !collectionJobMatchesStableRequest(input, job) {
		return false
	}
	return !windowToSupplied || equalWindowTime(input.Window.To, job.Window.To)
}

// Stable request scope excludes Window.To, which history callers derive at enqueue time.
func collectionJobMatchesStableRequest(input CollectionJobInput, job CollectionJob) bool {
	return collectionJobScopeMatches(input, job) &&
		input.ScanMode == job.ScanMode &&
		input.OnboardingLogin == job.OnboardingLogin &&
		equalWindowTime(input.Window.From, job.Window.From)
}

func collectionJobScopeMatches(input CollectionJobInput, job CollectionJob) bool {
	return input.PersonID == job.PersonID &&
		input.ForgeInstanceID == job.ForgeInstanceID &&
		input.SourceKey == job.SourceKey
}

func equalWindowTime(a, b time.Time) bool {
	if a.IsZero() || b.IsZero() {
		return a.IsZero() == b.IsZero()
	}
	return a.UTC().Truncate(time.Microsecond).Equal(b.UTC().Truncate(time.Microsecond))
}

func collectionJobForIdempotencyKey(ctx context.Context, tx pgx.Tx, input CollectionJobInput) (CollectionJob, bool, error) {
	var job CollectionJob
	var windowStart *time.Time
	err := tx.QueryRow(ctx, `
		SELECT j.id, j.person_id, j.forge_instance_id, j.source_key, j.scan_mode,
		       j.onboarding_login, j.window_start, j.window_end, j.cursor, j.due_at,
		       j.attempts, j.max_attempts
		FROM job_idempotency_keys k
		JOIN jobs j ON j.id = k.job_id
		WHERE k.person_id = $1 AND k.forge_instance_id = $2
		  AND k.source_key = $3 AND k.idempotency_key = $4`,
		input.PersonID, input.ForgeInstanceID, input.SourceKey, input.IdempotencyKey).
		Scan(&job.ID, &job.PersonID, &job.ForgeInstanceID, &job.SourceKey,
			&job.ScanMode, &job.OnboardingLogin, &windowStart, &job.Window.To, &job.Cursor,
			&job.DueAt, &job.Attempts, &job.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return CollectionJob{}, false, nil
	}
	if err != nil {
		return CollectionJob{}, false, fmt.Errorf("find idempotent collection job: %w", err)
	}
	if windowStart != nil {
		job.Window.From = windowStart.UTC()
	}
	job.Window.To = job.Window.To.UTC()
	job.DueAt = job.DueAt.UTC()
	return job, true, nil
}

// ClaimCollectionJob claims one due job of any source and starts a sync run.
func (s *Store) ClaimCollectionJob(ctx context.Context, owner string, lease time.Duration) (JobClaim, bool, error) {
	return s.ClaimCollectionJobForSources(ctx, owner, lease, nil)
}

// ClaimCollectionJobForSources claims one due job whose source is in sources,
// so a worker never claims work it has no connector for. Empty sources allows
// every source.
func (s *Store) ClaimCollectionJobForSources(ctx context.Context, owner string, lease time.Duration, sources []string) (claim JobClaim, found bool, claimErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if owner == "" || lease <= 0 {
		return JobClaim{}, false, errors.New("job claim requires owner and positive lease")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return JobClaim{}, false, fmt.Errorf("begin collection claim: %w", err)
	}
	defer rollbackTx(ctx, tx, "collection claim", &claimErr)
	if _, err := tx.Exec(ctx, `
		UPDATE jobs j
		SET status = 'failed', last_error = 'account resolution target is unavailable',
		    updated_at = now()
		WHERE j.status = 'queued' AND j.source_key = ANY($1)
		  AND NOT EXISTS (
		      SELECT 1 FROM source_accounts ga
		      WHERE ga.forge_instance_id = j.forge_instance_id AND ga.person_id = j.person_id
		  )
		  AND (j.onboarding_login = '' OR NOT EXISTS (
		      SELECT 1 FROM identity_assignments ia
		      JOIN identity_keys ik ON ik.id = ia.identity_key_id
		      WHERE ia.person_id = j.person_id AND ik.forge_instance_id = j.forge_instance_id
		        AND ik.kind = 'login' AND ik.normalized_value = j.onboarding_login
		  ))`, accountSourceKeys()); err != nil {
		return JobClaim{}, false, fmt.Errorf("fail collection jobs without an onboarding target: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs sr SET status = 'failed', finished_at = now()
		FROM jobs j
		WHERE j.sync_run_id = sr.id AND j.status = 'running'
		  AND j.lease_expires_at <= now() AND j.attempts >= j.max_attempts
		  AND sr.status = 'running' AND sr.finished_at IS NULL`); err != nil {
		return JobClaim{}, false, fmt.Errorf("finish exhausted expired sync runs: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET status = 'failed', lease_owner = '', fencing_token = NULL,
		                last_error = 'maximum attempts exhausted after lease expiry',
		                updated_at = now()
		WHERE status = 'running' AND lease_expires_at <= now()
		  AND attempts >= max_attempts`); err != nil {
		return JobClaim{}, false, fmt.Errorf("fail exhausted expired collection jobs: %w", err)
	}
	var job CollectionJob
	var oldRunID *uuid.UUID
	var windowStart *time.Time
	err = tx.QueryRow(ctx, `
		SELECT id, person_id, forge_instance_id, source_key, scan_mode, onboarding_login,
		       window_start, window_end, cursor, due_at, attempts, max_attempts, sync_run_id,
		       CASE WHEN cursor_failures_at = md5(cursor) THEN cursor_failures ELSE 0 END,
		       CASE WHEN cursor_failures_at = md5(cursor) THEN cursor_failed_fetches ELSE 0 END
		FROM jobs
		WHERE ((status = 'queued' AND GREATEST(due_at, COALESCE(retry_at, due_at),
		                                       COALESCE(rate_limit_reset_at, due_at)) <= now()
		        AND attempts < max_attempts)
		   OR (status = 'running' AND lease_expires_at <= now() AND attempts < max_attempts))
		  AND (cardinality($1::text[]) = 0 OR source_key = ANY($1))
		  AND NOT EXISTS (SELECT 1 FROM privacy_states ps WHERE ps.person_id = jobs.person_id AND ps.takedown_at IS NOT NULL)
		ORDER BY GREATEST(due_at, COALESCE(retry_at, due_at),
		                  COALESCE(rate_limit_reset_at, due_at)), created_at
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, append([]string{}, sources...)).Scan(&job.ID, &job.PersonID, &job.ForgeInstanceID, &job.SourceKey,
		&job.ScanMode, &job.OnboardingLogin, &windowStart, &job.Window.To, &job.Cursor, &job.DueAt,
		&job.Attempts, &job.MaxAttempts, &oldRunID, &job.CursorFailures, &job.CursorFailedFetches)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return JobClaim{}, false, fmt.Errorf("commit empty collection claim: %w", err)
		}
		return JobClaim{}, false, nil
	}
	if err != nil {
		return JobClaim{}, false, fmt.Errorf("select due collection job: %w", err)
	}
	if windowStart != nil {
		job.Window.From = windowStart.UTC()
	}
	keys, err := assignedActorKeys(ctx, tx, job.PersonID, job.ForgeInstanceID)
	if err != nil {
		return JobClaim{}, false, err
	}
	job.IdentityKeys = keys
	var accountNodeID, currentLogin string
	var accountCreatedAt time.Time
	var knownRepositories []string
	if isAccountSource(job.SourceKey) || isCommitSource(job.SourceKey) {
		var nodeID *string
		var createdAt *time.Time
		err := tx.QueryRow(ctx, `
			SELECT node_id, login, account_created_at FROM source_accounts
			WHERE forge_instance_id = $1 AND person_id = $2`,
			job.ForgeInstanceID, job.PersonID).Scan(&nodeID, &currentLogin, &createdAt)
		if nodeID != nil {
			accountNodeID = *nodeID
		}
		if createdAt != nil {
			accountCreatedAt = *createdAt
		}
		if errors.Is(err, pgx.ErrNoRows) {
			if isCommitSource(job.SourceKey) {
				return JobClaim{}, false, errors.New("commit collection requires a resolved source account")
			}
			currentLogin = job.OnboardingLogin
			if currentLogin == "" {
				return JobClaim{}, false, ErrOnboardingTargetUnavailable
			}
		} else if err != nil {
			return JobClaim{}, false, fmt.Errorf("load source account identifiers: %w", err)
		}
		if job.ScanMode == "backfill" && job.Window.From.IsZero() && !accountCreatedAt.IsZero() {
			job.Window.From = accountCreatedAt.UTC()
		}
		rows, err := tx.Query(ctx, `
			SELECT repository FROM known_repositories
			WHERE forge_instance_id = $1 AND person_id = $2 ORDER BY repository`,
			job.ForgeInstanceID, job.PersonID)
		if err != nil {
			return JobClaim{}, false, fmt.Errorf("load known repositories: %w", err)
		}
		knownRepositories, err = pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return JobClaim{}, false, fmt.Errorf("read known repositories: %w", err)
		}
	}
	if oldRunID != nil {
		if _, err := tx.Exec(ctx, `
			UPDATE sync_runs SET status = 'partial', finished_at = now()
			WHERE id = $1 AND status = 'running' AND finished_at IS NULL`, *oldRunID); err != nil {
			return JobClaim{}, false, fmt.Errorf("finish expired sync run: %w", err)
		}
	}
	runID := uuid.New()
	if _, err := tx.Exec(ctx, `
		INSERT INTO sync_runs (id, person_id, forge_instance_id, source_key, status, fetch_report)
		VALUES ($1, $2, $3, $4, 'running', '{"pages":[],"gaps":[],"errors":[]}')`,
		runID, job.PersonID, job.ForgeInstanceID, job.SourceKey); err != nil {
		return JobClaim{}, false, fmt.Errorf("start claimed sync run: %w", err)
	}
	token := uuid.New()
	var leaseExpiry time.Time
	err = tx.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'running', attempts = attempts + 1, lease_owner = $2,
		    lease_expires_at = now() + ($3 * interval '1 microsecond'), fencing_token = $4,
		    sync_run_id = $5, updated_at = now()
		WHERE id = $1
		RETURNING attempts, lease_expires_at`,
		job.ID, owner, lease.Microseconds(), token, runID).Scan(&job.Attempts, &leaseExpiry)
	if err != nil {
		return JobClaim{}, false, fmt.Errorf("assign collection job lease: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return JobClaim{}, false, fmt.Errorf("commit collection claim: %w", err)
	}
	job.Window.From = job.Window.From.UTC()
	job.Window.To = job.Window.To.UTC()
	return JobClaim{
		CollectionJob: job,
		Owner:         owner,
		Token:         token,
		LeaseExpiry:   leaseExpiry.UTC(),
		SyncRunID:     runID,
		AccountNodeID: accountNodeID, CurrentAccountLogin: currentLogin,
		KnownRepositories: knownRepositories,
	}, true, nil
}

// RenewCollectionLease extends a live claim without allowing a stale worker to
// renew work that has already been reclaimed.
func (s *Store) RenewCollectionLease(ctx context.Context, claim JobClaim, lease time.Duration) (renewErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if lease <= 0 {
		return errors.New("collection lease duration must be positive")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin collection lease renewal: %w", err)
	}
	defer rollbackTx(ctx, tx, "collection lease renewal", &renewErr)
	tag, err := tx.Exec(ctx, `
		UPDATE jobs SET lease_expires_at = now() + ($3 * interval '1 microsecond'), updated_at = now()
		WHERE id = $1 AND status = 'running' AND fencing_token = $2
		  AND lease_expires_at > now()`, claim.ID, claim.Token, lease.Microseconds())
	if err != nil {
		return fmt.Errorf("renew collection lease: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("renew collection lease: %w", ErrLeaseLost)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE rate_limit_reservations
		SET expires_at = now() + ($3 * interval '1 microsecond')
		WHERE job_id = $1 AND fencing_token = $2`,
		claim.ID, claim.Token, lease.Microseconds()); err != nil {
		return fmt.Errorf("renew collection quota reservation: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit collection lease renewal: %w", err)
	}
	return nil
}

// PersistCollectionPage stores a page and advances its cursor only when the
// connector completed the page successfully.
func (s *Store) PersistCollectionPage(ctx context.Context, claim JobClaim, page event.Page, report event.FetchReport, successful bool, normalizerVersion int, reservationID uuid.UUID) (done bool, persistErr error) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	if normalizerVersion < 1 {
		return false, errors.New("normalizer version must be positive")
	}
	if reservationID != uuid.Nil && report.RateLimitBucket == "" {
		return false, errors.New("quota reservation requires a reported bucket")
	}
	if len(page.Events) > 500 {
		return false, errors.New("connector page exceeds maximum size")
	}
	if successful && !page.Done && (page.NextCursor == "" || page.NextCursor == claim.Cursor) {
		return false, errors.New("incomplete connector page must advance its cursor")
	}
	if report.Requests < 0 || report.Pages < 0 ||
		report.RateLimitLimit != nil && *report.RateLimitLimit < 0 ||
		report.RateLimitRemaining != nil && *report.RateLimitRemaining < 0 ||
		report.RateLimitLimit != nil && report.RateLimitRemaining != nil &&
			*report.RateLimitRemaining > *report.RateLimitLimit {
		return false, errors.New("fetch report contains invalid counters")
	}
	for _, gap := range report.Gaps {
		if gap.From.IsZero() || gap.To.IsZero() || !gap.From.Before(gap.To) || gap.Reason == "" {
			return false, errors.New("fetch report contains an invalid coverage gap")
		}
	}
	for _, count := range report.ContributionCounts {
		if count.Date.IsZero() || count.Metric == "" || count.Value < 0 {
			return false, errors.New("fetch report contains an invalid contribution count")
		}
	}
	reportJSON, err := json.Marshal(report)
	if err != nil {
		return false, fmt.Errorf("encode fetch report: %w", err)
	}
	gapsJSON, err := json.Marshal(report.Gaps)
	if err != nil {
		return false, fmt.Errorf("encode fetch report gaps: %w", err)
	}
	errorsJSON, err := json.Marshal(report.Errors)
	if err != nil {
		return false, fmt.Errorf("encode fetch report errors: %w", err)
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin collection page persistence: %w", err)
	}
	defer rollbackTx(ctx, tx, "collection page persistence", &persistErr)
	if err := lockAvailablePerson(ctx, tx, claim.PersonID); err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, ErrLeaseLost
		}
		return false, err
	}
	if err := lockJobClaim(ctx, tx, claim.ID, claim.Token); err != nil {
		return false, err
	}
	provider := ""
	var hasRemovals bool
	if len(page.Events) > 0 {
		if err := tx.QueryRow(ctx, `SELECT provider, EXISTS (SELECT 1 FROM privacy_raw_removals)
			FROM forge_instances WHERE id = $1`, claim.ForgeInstanceID).Scan(&provider, &hasRemovals); err != nil {
			return false, fmt.Errorf("load forge provider for actor validation: %w", err)
		}
	}
	if successful && page.ResolvedAccount != nil {
		account := page.ResolvedAccount
		if _, err := trackGitHubAccountTx(ctx, tx, claim.PersonID, claim.ForgeInstanceID, GitHubAccount{
			AccountID: account.AccountID, NodeID: account.NodeID, Login: account.Login,
			AccountCreatedAt: account.CreatedAt,
		}, claim.OnboardingLogin); err != nil {
			return false, fmt.Errorf("persist resolved GitHub account: %w", err)
		}
	}
	for _, raw := range page.Events {
		if err := raw.Validate(claim.ForgeInstanceID); err != nil {
			return false, fmt.Errorf("validate connector event: %w", err)
		}
		if string(raw.Source) != claim.SourceKey {
			return false, fmt.Errorf("connector event source %q does not match job source %q", raw.Source, claim.SourceKey)
		}
		values, err := normalizeRawEventActors(provider, raw.Actors)
		if err != nil {
			return false, fmt.Errorf("validate actor values for event %s: %w", raw.ExternalID, err)
		}
		if hasRemovals {
			skip, err := rawSuppressed(ctx, tx, raw, values)
			if err != nil {
				return false, err
			}
			if skip {
				continue
			}
		}
		actorJSON, err := json.Marshal(raw.Actors)
		if err != nil {
			return false, fmt.Errorf("encode actor keys for event %s: %w", raw.ExternalID, err)
		}
		rawID, inserted, err := upsertRawEvent(ctx, tx, raw, actorJSON, successful, provider)
		if err != nil {
			return false, err
		}
		if !successful && !inserted {
			continue
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO normalization_jobs (raw_event_id, normalizer_version)
				SELECT $1, $2
				WHERE NOT EXISTS (
					SELECT 1 FROM normalization_jobs quarantine
					WHERE quarantine.raw_event_id = $1 AND quarantine.status = 'failed'
					  AND quarantine.last_error = $3
				)
				ON CONFLICT (raw_event_id, normalizer_version)
				DO UPDATE SET status = 'queued', retry_at = NULL, attempts = 0,
				              lease_owner = '', lease_expires_at = NULL, fencing_token = NULL,
				              last_error = '', updated_at = now()
				WHERE normalization_jobs.last_error <> $3`,
			rawID, normalizerVersion, LegacyActorQuarantineReason); err != nil {
			return false, fmt.Errorf("enqueue raw event normalization: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs
		SET fetch_report =
			jsonb_set(
				jsonb_set(
					jsonb_set(fetch_report, '{pages}', COALESCE(fetch_report->'pages', '[]'::jsonb) || $2::jsonb, true),
					'{gaps}', COALESCE(fetch_report->'gaps', '[]'::jsonb) || $3::jsonb, true),
				'{errors}', COALESCE(fetch_report->'errors', '[]'::jsonb) || $4::jsonb, true)
		WHERE id = $1 AND status = 'running' AND finished_at IS NULL`,
		claim.SyncRunID, reportJSON, gapsJSON, errorsJSON); err != nil {
		return false, fmt.Errorf("append collection page report: %w", err)
	}
	for _, count := range report.ContributionCounts {
		if _, err := tx.Exec(ctx, `
			INSERT INTO contribution_counts
				(id, person_id, forge_instance_id, activity_date, metric, kind, value)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			uuid.New(), claim.PersonID, claim.ForgeInstanceID,
			count.Date.UTC().Format("2006-01-02"), count.Metric, count.Kind, count.Value); err != nil {
			return false, fmt.Errorf("persist source contribution count: %w", err)
		}
	}
	for _, gap := range report.Gaps {
		if _, err := tx.Exec(ctx, `
			INSERT INTO sync_coverage
				(id, person_id, forge_instance_id, source_key, range_start, range_end,
				 status, gap_reason, sync_run_id, coverage_scope)
			VALUES ($1, $2, $3, $4, $5, $6, 'gap', $7, $8, $9)`,
			uuid.New(), claim.PersonID, claim.ForgeInstanceID, claim.SourceKey,
			gap.From.UTC(), gap.To.UTC(), gap.Reason, claim.SyncRunID, report.CoverageScope); err != nil {
			return false, fmt.Errorf("record collection coverage gap: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO collection_scan_gaps (job_id, range_start, range_end, gap_reason, boundary)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (job_id, range_start, range_end, gap_reason) DO NOTHING`,
			claim.ID, gap.From.UTC(), gap.To.UTC(), gap.Reason, gap.Boundary); err != nil {
			return false, fmt.Errorf("record logical scan gap: %w", err)
		}
	}
	if report.RateLimitBucket != "" {
		if err := recordRateLimitTx(ctx, tx, report.RateLimitBucket,
			report.RateLimitRemaining, report.RateLimitResetAt, reservationID); err != nil {
			return false, err
		}
		if report.RateLimitResetAt != nil {
			rateLimitExhausted := report.RateLimitRemaining != nil && *report.RateLimitRemaining == 0
			if _, err := tx.Exec(ctx, `
				UPDATE jobs
				SET rate_limit_reset_at = CASE WHEN $3 THEN $4::timestamptz ELSE NULL END,
				    updated_at = now()
				WHERE id = $1 AND fencing_token = $2`,
				claim.ID, claim.Token, rateLimitExhausted, report.RateLimitResetAt.UTC()); err != nil {
				return false, fmt.Errorf("store collection rate-limit reset: %w", err)
			}
		}
	}
	if !successful {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit partial collection page: %w", err)
		}
		return false, nil
	}
	for _, repo := range report.KnownRepositories {
		if _, err := tx.Exec(ctx, `
			INSERT INTO known_repositories (person_id, forge_instance_id, repository)
			VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
			claim.PersonID, claim.ForgeInstanceID, repo); err != nil {
			return false, fmt.Errorf("persist known repository: %w", err)
		}
	}
	scanComplete, reachableComplete := false, false
	if page.Done {
		var gapCount, retryableGaps int
		if err := tx.QueryRow(ctx, `
			SELECT count(*), count(*) FILTER (WHERE NOT boundary)
			FROM collection_scan_gaps WHERE job_id = $1`, claim.ID).Scan(&gapCount, &retryableGaps); err != nil {
			return false, fmt.Errorf("count scan coverage gaps: %w", err)
		}
		scanComplete = gapCount == 0
		reachableComplete = retryableGaps == 0
	}
	if err := advanceCollectionCursor(ctx, tx, claim, page.NextCursor, reachableComplete); err != nil {
		return false, err
	}
	if progress := report.Progress; progress != nil {
		var completed, total *int
		if progress.Counted {
			completed, total = &progress.Completed, &progress.Total
		}
		// progress_at ties the progress to the cursor just stored.
		if _, err := tx.Exec(ctx, `
			UPDATE jobs
			SET progress_stage = $3, progress_completed = $4, progress_total = $5, progress_at = md5(cursor)
			WHERE id = $1 AND fencing_token = $2`,
			claim.ID, claim.Token, progress.Stage, completed, total); err != nil {
			return false, fmt.Errorf("store collection progress: %w", err)
		}
	}
	if page.Done {
		runStatus := "succeeded"
		if !scanComplete {
			runStatus = "partial"
		} else {
			start := claim.Window.From
			if start.IsZero() {
				start = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO sync_coverage
					(id, person_id, forge_instance_id, source_key, range_start, range_end,
					 status, sync_run_id, coverage_scope)
				VALUES ($1, $2, $3, $4, $5, $6, 'complete', $7, $8)`,
				uuid.New(), claim.PersonID, claim.ForgeInstanceID, claim.SourceKey,
				start.UTC(), claim.Window.To.UTC(), claim.SyncRunID, report.CoverageScope); err != nil {
				return false, fmt.Errorf("record completed collection coverage: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sync_runs SET status = $2, finished_at = now()
			WHERE id = $1 AND status = 'running' AND finished_at IS NULL`,
			claim.SyncRunID, runStatus); err != nil {
			return false, fmt.Errorf("finish completed collection run: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE jobs
			SET status = 'succeeded', lease_owner = '', lease_expires_at = NULL,
			    fencing_token = NULL, retry_at = NULL, last_error = '', updated_at = now()
			WHERE id = $1 AND fencing_token = $2`, claim.ID, claim.Token); err != nil {
			return false, fmt.Errorf("complete collection job: %w", err)
		}
		var traversedRepositories []string
		if isCommitSource(claim.SourceKey) && len(claim.KnownRepositories) > 0 {
			switch {
			case report.TraversedRepositories != nil:
				if reachableComplete {
					traversedRepositories = report.TraversedRepositories
				}
			case scanComplete:
				// Collectors from an earlier release did not report the
				// traversed set. A complete scan is safe to attribute to the
				// current stable selection.
				selected, _, err := commitpkg.SelectRepositories(claim.KnownRepositories, s.commitMaxRepos)
				if err != nil {
					return false, fmt.Errorf("select commit scan repositories: %w", err)
				}
				traversedRepositories = selected
			}
		}
		if len(traversedRepositories) > 0 {
			if _, err := tx.Exec(ctx, `
				UPDATE known_repositories SET commit_scanned_through = $5
				WHERE forge_instance_id = $1 AND person_id = $2
				  AND repository = ANY($3) AND repository = ANY($4)
				  AND ($6 <> 'incremental' OR commit_scanned_through >= $7)`,
				claim.ForgeInstanceID, claim.PersonID, traversedRepositories,
				claim.KnownRepositories, claim.Window.To.UTC(), claim.ScanMode,
				claim.Window.From.UTC()); err != nil {
				return false, fmt.Errorf("record commit scan repository progress: %w", err)
			}
		}
		if claim.SourceKey == SourceGitHubHistory ||
			claim.SourceKey == SourceGitLabHistory ||
			claim.SourceKey == SourceForgejoHistory {
			if err := s.enqueueCommitScanTx(ctx, tx, claim); err != nil {
				return false, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit collection page: %w", err)
	}
	return page.Done, nil
}

func (s *Store) enqueueCommitScanTx(ctx context.Context, tx pgx.Tx, claim JobClaim) error {
	profile, err := profileForForge(ctx, tx, claim.ForgeInstanceID)
	if err != nil {
		return err
	}
	if profile.Key != claim.SourceKey || profile.CommitKey == "" {
		return nil
	}
	var accountCreatedAt *time.Time
	if err := tx.QueryRow(ctx, `
		SELECT account_created_at FROM source_accounts
		WHERE forge_instance_id = $1 AND person_id = $2`,
		claim.ForgeInstanceID, claim.PersonID).Scan(&accountCreatedAt); err != nil {
		return fmt.Errorf("load account date for commit scan: %w", err)
	}
	input := CollectionJobInput{
		PersonID: claim.PersonID, ForgeInstanceID: claim.ForgeInstanceID,
		SourceKey: profile.CommitKey, ScanMode: "backfill", Window: event.Window{To: claim.Window.To},
	}
	if accountCreatedAt != nil {
		input.Window.From = accountCreatedAt.UTC()
	}
	var backfillComplete bool
	var completedThrough *time.Time
	err = tx.QueryRow(ctx, `
		SELECT backfill_complete, completed_through FROM checkpoints
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3`,
		claim.PersonID, claim.ForgeInstanceID, profile.CommitKey).
		Scan(&backfillComplete, &completedThrough)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return fmt.Errorf("load commit scan checkpoint: %w", err)
	case backfillComplete && completedThrough != nil:
		rows, err := tx.Query(ctx, `
			SELECT repository FROM known_repositories
			WHERE forge_instance_id = $1 AND person_id = $2 ORDER BY repository`,
			claim.ForgeInstanceID, claim.PersonID)
		if err != nil {
			return fmt.Errorf("load commit scan repository selection: %w", err)
		}
		knownRepositories, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("read commit scan repository selection: %w", err)
		}
		selected, _, err := commitpkg.SelectRepositories(knownRepositories, s.commitMaxRepos)
		if err != nil {
			return fmt.Errorf("select commit scan repositories: %w", err)
		}
		var unscanned bool
		if len(selected) > 0 {
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS (
					SELECT 1 FROM known_repositories
					WHERE forge_instance_id = $1 AND person_id = $2
					  AND repository = ANY($3)
					  AND (commit_scanned_through IS NULL OR commit_scanned_through < $4))`,
				claim.ForgeInstanceID, claim.PersonID, selected,
				completedThrough.Add(-7*24*time.Hour).UTC()).Scan(&unscanned); err != nil {
				return fmt.Errorf("check commit scan repository progress: %w", err)
			}
		}
		if !unscanned {
			input.ScanMode = "incremental"
			input.Window.From = completedThrough.Add(-7 * 24 * time.Hour).UTC()
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO jobs
			(id, person_id, forge_instance_id, source_key, status, due_at, max_attempts,
			 cursor, scan_mode, onboarding_login, window_start, window_end)
		VALUES ($1, $2, $3, $4, 'queued', now(), 10, '', $5, '', $6, $7)
		ON CONFLICT (person_id, forge_instance_id, source_key)
			WHERE status IN ('queued', 'running')
		DO NOTHING`,
		uuid.New(), claim.PersonID, claim.ForgeInstanceID, profile.CommitKey,
		input.ScanMode, nullableTime(input.Window.From), input.Window.To); err != nil {
		return fmt.Errorf("enqueue commit history scan: %w", err)
	}
	return nil
}

// RetryOptions describes the failed fetch a job is retried after.
type RetryOptions struct {
	// ServerFailure marks a forge-side error on a commit listing; only
	// consecutive ones at the same cursor are counted as cursor failures.
	ServerFailure bool
	// RateLimited marks a retry that waits for a rate limit or a pause the
	// forge asked for, so the job list can tell it from an ordinary retry.
	RateLimited bool
}

// RetryCollectionJob releases a claimed job for a bounded retry or marks it
// failed after its configured attempt limit.
func (s *Store) RetryCollectionJob(
	ctx context.Context, claim JobClaim, cause error, retryAt time.Time, options RetryOptions,
) (retryErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	waitReason := "retry"
	if options.RateLimited {
		waitReason = "rate_limit"
	}
	if cause == nil {
		return errors.New("collection retry requires a cause")
	}
	status := "queued"
	if claim.Attempts >= claim.MaxAttempts {
		status = "failed"
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin collection retry: %w", err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			retryErr = errors.Join(retryErr, fmt.Errorf("rollback collection retry: %w", err))
		}
	}()
	if err := lockJobClaim(ctx, tx, claim.ID, claim.Token); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = $3, retry_at = CASE WHEN $3 = 'queued' THEN $4::timestamptz ELSE NULL END,
		    rate_limit_reset_at = CASE WHEN $3 = 'queued' THEN $4::timestamptz ELSE NULL END,
		    lease_owner = '', lease_expires_at = NULL, fencing_token = NULL,
		    last_error = $5,
		    cursor_failures = CASE
		        WHEN NOT $6 THEN 0
		        WHEN cursor_failures_at = md5(cursor) THEN cursor_failures + 1
		        ELSE 1
		    END,
		    cursor_failed_fetches = CASE
		        WHEN cursor_failures_at = md5(cursor) THEN cursor_failed_fetches + 1
		        ELSE 1
		    END,
		    cursor_failures_at = md5(cursor),
		    wait_reason = CASE WHEN $3 = 'queued' THEN $7 ELSE '' END,
		    wait_until = CASE WHEN $3 = 'queued' THEN $4::timestamptz ELSE NULL END,
		    updated_at = now()
		WHERE id = $1 AND status = 'running' AND fencing_token = $2`,
		claim.ID, claim.Token, status, retryAt.UTC(), cause.Error(), options.ServerFailure, waitReason)
	if err != nil {
		return fmt.Errorf("retry collection job: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("retry collection job: %w", ErrLeaseLost)
	}
	var pageCount int
	if err := tx.QueryRow(ctx, `
		SELECT jsonb_array_length(COALESCE(fetch_report->'pages', '[]'::jsonb))
		FROM sync_runs WHERE id = $1`, claim.SyncRunID).Scan(&pageCount); err != nil {
		return fmt.Errorf("read failed collection report: %w", err)
	}
	runStatus := "failed"
	if pageCount > 0 {
		runStatus = "partial"
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs SET status = $2, finished_at = now()
		WHERE id = $1 AND status = 'running' AND finished_at IS NULL`,
		claim.SyncRunID, runStatus); err != nil {
		return fmt.Errorf("finish failed collection run: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit collection retry: %w", err)
	}
	return nil
}

// DeferCollectionJob returns a claimed job to the queue without consuming a
// fetch attempt, for example when a shared quota bucket is empty.
func (s *Store) DeferCollectionJob(ctx context.Context, claim JobClaim, retryAt time.Time) (deferErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin collection deferral: %w", err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			deferErr = errors.Join(deferErr, fmt.Errorf("rollback collection deferral: %w", err))
		}
	}()
	if err := lockJobClaim(ctx, tx, claim.ID, claim.Token); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'queued', attempts = GREATEST(attempts - 1, 0), retry_at = $3,
		    rate_limit_reset_at = $3, lease_owner = '', lease_expires_at = NULL,
		    fencing_token = NULL, wait_reason = 'rate_limit', wait_until = $3, updated_at = now()
		WHERE id = $1 AND fencing_token = $2`, claim.ID, claim.Token, retryAt.UTC()); err != nil {
		return fmt.Errorf("defer collection job: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs SET status = 'canceled', finished_at = now()
		WHERE id = $1 AND status = 'running' AND finished_at IS NULL`, claim.SyncRunID); err != nil {
		return fmt.Errorf("finish deferred sync run: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit collection deferral: %w", err)
	}
	return nil
}

// FailCollectionJob permanently fails a job that cannot be processed by this
// worker configuration.
func (s *Store) FailCollectionJob(ctx context.Context, claim JobClaim, reason string) (failErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if reason == "" {
		return errors.New("collection failure reason is required")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin collection failure: %w", err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			failErr = errors.Join(failErr, fmt.Errorf("rollback collection failure: %w", err))
		}
	}()
	if err := lockJobClaim(ctx, tx, claim.ID, claim.Token); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET status = 'failed', lease_owner = '', lease_expires_at = NULL,
		                fencing_token = NULL, retry_at = NULL, last_error = $3, updated_at = now()
		WHERE id = $1 AND fencing_token = $2`, claim.ID, claim.Token, reason); err != nil {
		return fmt.Errorf("fail collection job: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs SET status = 'failed', finished_at = now()
		WHERE id = $1 AND status = 'running' AND finished_at IS NULL`, claim.SyncRunID); err != nil {
		return fmt.Errorf("finish permanently failed sync run: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit collection failure: %w", err)
	}
	return nil
}

// ReleaseCollectionJob returns a canceled live job to the due queue, or marks
// it failed when its configured attempt limit is exhausted.
func (s *Store) ReleaseCollectionJob(ctx context.Context, claim JobClaim) (releaseErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin collection release: %w", err)
	}
	defer rollbackTx(ctx, tx, "collection release", &releaseErr)
	if err := lockJobClaim(ctx, tx, claim.ID, claim.Token); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
		                due_at = now(), retry_at = NULL,
		                rate_limit_reset_at = CASE WHEN attempts >= max_attempts THEN NULL ELSE rate_limit_reset_at END,
		                lease_owner = '', lease_expires_at = NULL, fencing_token = NULL,
		                last_error = CASE WHEN attempts >= max_attempts THEN 'maximum attempts exhausted after release'
		                                  ELSE last_error END,
		                updated_at = now()
		WHERE id = $1 AND fencing_token = $2`, claim.ID, claim.Token); err != nil {
		return fmt.Errorf("release canceled collection job: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs SET status = 'canceled', finished_at = now()
		WHERE id = $1 AND status = 'running' AND finished_at IS NULL`, claim.SyncRunID); err != nil {
		return fmt.Errorf("finish canceled collection run: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit collection release: %w", err)
	}
	return nil
}

func lockJobClaim(ctx context.Context, tx pgx.Tx, jobID, token uuid.UUID) error {
	var lockedID uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT id FROM jobs
		WHERE id = $1 AND status = 'running' AND fencing_token = $2
		  AND lease_expires_at > now()
		FOR UPDATE`, jobID, token).Scan(&lockedID)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lock collection job: %w", ErrLeaseLost)
	}
	if err != nil {
		return fmt.Errorf("lock collection job: %w", err)
	}
	return nil
}

func assignedActorKeys(ctx context.Context, tx pgx.Tx, personID, instanceID uuid.UUID) ([]event.ActorKey, error) {
	rows, err := tx.Query(ctx, `
		  SELECT ik.kind, ik.value, ik.forge_instance_id
		  FROM identity_assignments ia
		  JOIN identity_keys ik ON ik.id = ia.identity_key_id
		  WHERE ia.person_id = $1
		    AND (ik.forge_instance_id IS NULL OR ik.forge_instance_id = $2)
		  ORDER BY ik.kind, ik.normalized_value`, personID, instanceID)
	if err != nil {
		return nil, fmt.Errorf("load assigned collection identities: %w", err)
	}
	defer rows.Close()
	keys := make([]event.ActorKey, 0)
	for rows.Next() {
		var kind, value string
		var forgeID *uuid.UUID
		if err := rows.Scan(&kind, &value, &forgeID); err != nil {
			return nil, fmt.Errorf("scan assigned collection identity: %w", err)
		}
		keys = append(keys, event.ActorKey{
			IdentityKey:     identity.Key{Kind: identity.Kind(kind), Value: value},
			ForgeInstanceID: forgeID,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate assigned collection identities: %w", err)
	}
	return keys, nil
}

// Skip the entire original even when another person's scan found it.
func rawSuppressed(ctx context.Context, tx pgx.Tx, raw event.RawEvent, values []string) (bool, error) {
	scopes := make([]uuid.UUID, len(values))
	kinds := make([]string, len(values))
	for i, actor := range raw.Actors {
		if actor.Key.ForgeInstanceID != nil {
			scopes[i] = *actor.Key.ForgeInstanceID
		}
		kinds[i] = string(actor.Key.IdentityKey.Kind)
	}
	var skip bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM privacy_raw_removals
		               WHERE category = 'event' AND fingerprint = privacy_fingerprint($1,'event',$2))
		    OR EXISTS (SELECT 1 FROM unnest($3::uuid[], $4::text[], $5::text[]) a(scope,kind,value)
		               JOIN privacy_raw_removals r ON r.category = 'identity'
		                   AND r.fingerprint = privacy_fingerprint(a.scope,a.kind,a.value))`,
		raw.ForgeInstanceID, raw.ExternalID, scopes, kinds, values).Scan(&skip)
	if err != nil {
		return false, fmt.Errorf("check raw suppression: %w", err)
	}
	return skip, nil
}

func upsertRawEvent(ctx context.Context, tx pgx.Tx, raw event.RawEvent, actorJSON []byte, successful bool, provider string) (uuid.UUID, bool, error) {
	eventID := uuid.New()
	var storedActors []event.Actor
	query := `
		INSERT INTO raw_events
			(id, forge_instance_id, external_id, source_key, kind, occurred_at, payload,
			 actor_keys, payload_schema_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (forge_instance_id, external_id)
		DO NOTHING
		RETURNING id, actor_keys`
	if successful {
		query = `
			INSERT INTO raw_events
				(id, forge_instance_id, external_id, source_key, kind, occurred_at, payload,
				 actor_keys, payload_schema_version)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (forge_instance_id, external_id)
			DO UPDATE SET source_key = EXCLUDED.source_key,
			              kind = EXCLUDED.kind,
			              occurred_at = COALESCE(EXCLUDED.occurred_at, raw_events.occurred_at),
			              payload = EXCLUDED.payload,
			              actor_keys = CASE
			                  WHEN raw_events.kind = 'commit'
			                   AND jsonb_typeof(raw_events.actor_keys) = 'array'
			                   AND jsonb_typeof(EXCLUDED.actor_keys) = 'array'
			                  THEN (SELECT COALESCE(jsonb_agg(DISTINCT merged.actor), '[]'::jsonb)
			                        FROM jsonb_array_elements(raw_events.actor_keys || EXCLUDED.actor_keys)
			                             AS merged(actor))
			                  ELSE EXCLUDED.actor_keys
			              END,
			              payload_schema_version = EXCLUDED.payload_schema_version,
			              observed_at = now()
			WHERE NOT EXISTS (
				SELECT 1 FROM normalization_jobs quarantine
				WHERE quarantine.raw_event_id = raw_events.id
				  AND quarantine.status = 'failed'
				  AND quarantine.last_error = $10
			)
			RETURNING id, actor_keys`
	}
	queryArgs := []any{eventID, raw.ForgeInstanceID, raw.ExternalID,
		string(raw.Source), string(raw.Kind), raw.OccurredAt, raw.Payload, actorJSON,
		raw.PayloadSchemaVersion}
	if successful {
		queryArgs = append(queryArgs, LegacyActorQuarantineReason)
	}
	err := tx.QueryRow(ctx, query, queryArgs...).Scan(&eventID, &storedActors)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `
			SELECT id FROM raw_events
			WHERE forge_instance_id = $1 AND external_id = $2`,
			raw.ForgeInstanceID, raw.ExternalID).Scan(&eventID)
		if err != nil {
			return uuid.Nil, false, fmt.Errorf("find existing raw event %s: %w", raw.ExternalID, err)
		}
		return eventID, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("persist raw event %s: %w", raw.ExternalID, err)
	}
	if err := replaceRawEventActorKeys(ctx, tx, eventID, storedActors, provider); err != nil {
		return uuid.Nil, false, err
	}
	return eventID, true, nil
}

func normalizeRawEventActors(provider string, actors []event.Actor) ([]string, error) {
	normalized := make([]string, len(actors))
	for i, actor := range actors {
		value, err := identity.Normalize(provider, actor.Key.IdentityKey.Kind, actor.Key.IdentityKey.Value)
		if err != nil {
			return nil, fmt.Errorf("actor %d: %w", i, err)
		}
		normalized[i] = value
	}
	return normalized, nil
}

func replaceRawEventActorKeys(ctx context.Context, tx pgx.Tx, rawEventID uuid.UUID, actors []event.Actor, provider string) error {
	if _, err := tx.Exec(ctx, "DELETE FROM raw_event_actor_keys WHERE raw_event_id = $1", rawEventID); err != nil {
		return fmt.Errorf("delete indexed raw event actor identities: %w", err)
	}
	for _, actor := range actors {
		key := actor.Key
		normalized, err := identity.Normalize(provider, key.IdentityKey.Kind, key.IdentityKey.Value)
		if err != nil {
			return fmt.Errorf("normalize actor identity for raw event %s: %w", rawEventID, err)
		}
		scopeID := uuid.Nil
		if key.ForgeInstanceID != nil {
			scopeID = *key.ForgeInstanceID
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO raw_event_actor_keys (raw_event_id, kind, forge_instance_id, normalized_value)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT DO NOTHING`,
			rawEventID, key.IdentityKey.Kind, scopeID, normalized); err != nil {
			return fmt.Errorf("index raw event actor identity: %w", err)
		}
	}
	return nil
}

func advanceCollectionCursor(ctx context.Context, tx pgx.Tx, claim JobClaim, cursor string, scanComplete bool) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO checkpoints
			(person_id, forge_instance_id, source_key, cursor, incremental_cursor,
			 backfill_complete, completed_through)
		VALUES ($1, $2, $3, CASE WHEN $4 = 'backfill' THEN $5 ELSE '' END,
		                   CASE WHEN $4 = 'incremental' THEN $5 ELSE '' END,
		                   ($4 = 'backfill' AND $6),
		                   CASE WHEN $6 THEN $7::timestamptz ELSE NULL::timestamptz END)
		ON CONFLICT (person_id, forge_instance_id, source_key)
		DO UPDATE SET cursor = CASE WHEN $4 = 'backfill' THEN EXCLUDED.cursor ELSE checkpoints.cursor END,
		              incremental_cursor = CASE WHEN $4 = 'incremental' THEN EXCLUDED.incremental_cursor ELSE checkpoints.incremental_cursor END,
		              backfill_complete = CASE WHEN $4 = 'backfill' AND $6 THEN true ELSE checkpoints.backfill_complete END,
		              completed_through = CASE
		                  WHEN $6
		                  THEN GREATEST(COALESCE(checkpoints.completed_through, EXCLUDED.completed_through),
		                                EXCLUDED.completed_through)
		                  ELSE checkpoints.completed_through
		              END,
		              updated_at = now()`,
		claim.PersonID, claim.ForgeInstanceID, claim.SourceKey, claim.ScanMode, cursor,
		scanComplete, claim.Window.To.UTC()); err != nil {
		return fmt.Errorf("advance collection checkpoint: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET cursor = $3, updated_at = now()
		WHERE id = $1 AND fencing_token = $2`, claim.ID, claim.Token, cursor); err != nil {
		return fmt.Errorf("advance collection job cursor: %w", err)
	}
	return nil
}

func recordRateLimitTx(ctx context.Context, tx pgx.Tx, bucket string, remaining *int, resetAt *time.Time, reservationID uuid.UUID) error {
	if bucket == "" || remaining != nil && *remaining < 0 {
		return errors.New("rate-limit report has invalid bucket or counters")
	}
	if resetAt != nil {
		normalizedReset := resetAt.UTC().Truncate(time.Microsecond)
		resetAt = &normalizedReset
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO rate_limit_buckets (bucket_key) VALUES ($1)
		ON CONFLICT (bucket_key) DO NOTHING`, bucket); err != nil {
		return fmt.Errorf("record upstream rate limit: %w", err)
	}
	var currentRemaining *int
	var currentReset *time.Time
	if err := tx.QueryRow(ctx, `
		SELECT remaining, reset_at FROM rate_limit_buckets
		WHERE bucket_key = $1 FOR UPDATE`, bucket).Scan(&currentRemaining, &currentReset); err != nil {
		return fmt.Errorf("lock upstream rate-limit bucket: %w", err)
	}
	if reservationID != uuid.Nil {
		tag, err := tx.Exec(ctx, `
			DELETE FROM rate_limit_reservations
			WHERE id = $1 AND bucket_key = $2`, reservationID, bucket)
		if err != nil {
			return fmt.Errorf("settle upstream quota reservation: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("settle upstream quota reservation: %w", ErrLeaseLost)
		}
	}
	var inFlight int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM rate_limit_reservations WHERE bucket_key = $1`, bucket).Scan(&inFlight); err != nil {
		return fmt.Errorf("count outstanding quota reservations: %w", err)
	}

	now := time.Now().UTC()
	newWindow := resetAt != nil && (currentReset == nil || resetAt.After(*currentReset))
	if currentReset != nil && !currentReset.After(now) {
		currentRemaining = nil
		currentReset = nil
		newWindow = resetAt != nil
	}
	var nextRemaining *int
	if remaining != nil {
		reportedAvailable := max(0, *remaining-inFlight)
		switch {
		case newWindow || currentRemaining == nil:
			nextRemaining = &reportedAvailable
		case reportedAvailable < *currentRemaining:
			nextRemaining = &reportedAvailable
		default:
			nextRemaining = currentRemaining
		}
	} else {
		nextRemaining = currentRemaining
	}
	nextReset := currentReset
	if resetAt != nil && (nextReset == nil || resetAt.After(*nextReset)) {
		nextReset = resetAt
	}
	_, err := tx.Exec(ctx, `
		UPDATE rate_limit_buckets
		SET remaining = $2, reset_at = $3, in_flight = $4, updated_at = now()
		WHERE bucket_key = $1`, bucket, nextRemaining, nextReset, inFlight)
	if err != nil {
		return fmt.Errorf("update upstream rate-limit bucket: %w", err)
	}
	return nil
}

// ReserveRateLimit reserves one request from a provider quota bucket.
func (s *Store) ReserveRateLimit(ctx context.Context, bucket string, claim JobClaim, lease time.Duration) (reservation QuotaReservation, reserveErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if bucket == "" || lease <= 0 {
		return QuotaReservation{}, errors.New("rate-limit reservation requires bucket and positive lease")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return QuotaReservation{}, fmt.Errorf("begin rate-limit reservation: %w", err)
	}
	defer rollbackTx(ctx, tx, "rate-limit reservation", &reserveErr)
	if err := lockJobClaim(ctx, tx, claim.ID, claim.Token); err != nil {
		return QuotaReservation{}, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO rate_limit_buckets (bucket_key)
		VALUES ($1) ON CONFLICT (bucket_key) DO NOTHING`, bucket); err != nil {
		return QuotaReservation{}, fmt.Errorf("create rate-limit bucket: %w", err)
	}
	var remaining *int
	var resetAt *time.Time
	var inFlight int
	err = tx.QueryRow(ctx, `
		SELECT remaining, reset_at, in_flight
		FROM rate_limit_buckets WHERE bucket_key = $1 FOR UPDATE`, bucket).
		Scan(&remaining, &resetAt, &inFlight)
	if err != nil {
		return QuotaReservation{}, fmt.Errorf("load rate-limit bucket: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM rate_limit_reservations
		WHERE bucket_key = $1 AND expires_at <= now()`, bucket); err != nil {
		return QuotaReservation{}, fmt.Errorf("reclaim expired quota reservations: %w", err)
	}
	var remainingReservations int
	if resetAt != nil && !resetAt.After(time.Now().UTC()) {
		remaining = nil
		resetAt = nil
		if _, err := tx.Exec(ctx, `
			UPDATE rate_limit_buckets SET remaining = NULL, reset_at = NULL,
			                             updated_at = now()
			WHERE bucket_key = $1`, bucket); err != nil {
			return QuotaReservation{}, fmt.Errorf("reset expired rate-limit bucket: %w", err)
		}
	}
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM rate_limit_reservations WHERE bucket_key = $1`, bucket).
		Scan(&remainingReservations); err != nil {
		return QuotaReservation{}, fmt.Errorf("count live quota reservations: %w", err)
	}
	inFlight = remainingReservations
	reservation = QuotaReservation{Granted: true}
	switch {
	case remaining != nil && *remaining == 0:
		reservation.Granted = false
		reservation.ResetAt = resetAt
	case remaining == nil && inFlight > 0:
		reservation.Granted = false
		reservation.ResetAt = resetAt
	default:
		if remaining != nil {
			*remaining--
		}
		reservation.ID = uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO rate_limit_reservations (id, bucket_key, job_id, fencing_token, expires_at)
			VALUES ($1, $2, $3, $4, now() + ($5 * interval '1 microsecond'))`,
			reservation.ID, bucket, claim.ID, claim.Token, lease.Microseconds()); err != nil {
			return QuotaReservation{}, fmt.Errorf("create provider quota reservation: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE rate_limit_buckets
			SET remaining = $2, in_flight = $3 + 1, updated_at = now()
			WHERE bucket_key = $1`, bucket, remaining, inFlight); err != nil {
			return QuotaReservation{}, fmt.Errorf("reserve provider quota: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return QuotaReservation{}, fmt.Errorf("commit rate-limit reservation: %w", err)
	}
	if reservation.ResetAt != nil {
		value := reservation.ResetAt.UTC()
		reservation.ResetAt = &value
	}
	return reservation, nil
}

func rollbackTx(ctx context.Context, tx pgx.Tx, operation string, resultErr *error) {
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		*resultErr = errors.Join(*resultErr, fmt.Errorf("rollback %s: %w", operation, err))
	}
}

// ReleaseRateLimit settles an attempted request whose response could not be persisted.
func (s *Store) ReleaseRateLimit(ctx context.Context, reservationID uuid.UUID) (releaseErr error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if reservationID == uuid.Nil {
		return errors.New("quota reservation ID is required")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin quota reservation settlement: %w", err)
	}
	defer rollbackTx(ctx, tx, "quota reservation settlement", &releaseErr)
	var bucket string
	err = tx.QueryRow(ctx, `
		SELECT bucket_key FROM rate_limit_reservations WHERE id = $1`, reservationID).Scan(&bucket)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit already settled quota reservation: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("find quota reservation: %w", err)
	}
	var lockedBucket string
	if err := tx.QueryRow(ctx, `
		SELECT bucket_key FROM rate_limit_buckets WHERE bucket_key = $1 FOR UPDATE`, bucket).Scan(&lockedBucket); err != nil {
		return fmt.Errorf("lock quota reservation bucket: %w", err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM rate_limit_reservations WHERE id = $1", reservationID); err != nil {
		return fmt.Errorf("settle quota reservation: %w", err)
	}
	var inFlight int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM rate_limit_reservations WHERE bucket_key = $1`, bucket).Scan(&inFlight); err != nil {
		return fmt.Errorf("count outstanding quota reservations: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE rate_limit_buckets SET in_flight = $2, updated_at = now()
		WHERE bucket_key = $1`, bucket, inFlight); err != nil {
		return fmt.Errorf("update settled quota reservations: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit quota reservation settlement: %w", err)
	}
	return nil
}

func nullableTime(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	value = value.UTC()
	return &value
}
