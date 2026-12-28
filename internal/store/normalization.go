// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
	"github.com/project-uatu/backend/internal/normalizer"
)

// LegacyActorQuarantineReason is the stable failed-job marker for manual remediation.
// Operators must repair the stored actors and explicitly requeue the job; automatic
// collection and identity-update paths preserve this marker.
const LegacyActorQuarantineReason = "legacy actor identity requires explicit remediation"

// ErrLegacyActorQuarantine identifies stored actor evidence that cannot be normalized safely.
var ErrLegacyActorQuarantine = errors.New(LegacyActorQuarantineReason)

// ClaimNormalizationJob claims one due normalization item and loads its raw event.
// Unsafe legacy actors are failed and committed before the next due item is claimed.
func (s *Store) ClaimNormalizationJob(ctx context.Context, owner string, version int, lease time.Duration) (NormalizationClaim, bool, error) {
	return s.claimNormalizationJobs(ctx, owner, version, lease, false)
}

// ClaimIdentityNormalizationJob claims a due identity-driven normalization
// generation. These jobs use the current normalizer but retain their operation
// and generation IDs for audit and stale-generation protection.
func (s *Store) ClaimIdentityNormalizationJob(ctx context.Context, owner string, lease time.Duration) (NormalizationClaim, bool, error) {
	return s.claimNormalizationJobs(ctx, owner, 0, lease, true)
}

func (s *Store) claimNormalizationJobs(ctx context.Context, owner string, version int, lease time.Duration, identityOnly bool) (NormalizationClaim, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if owner == "" || lease <= 0 || !identityOnly && version < 1 || identityOnly && version != 0 {
		return NormalizationClaim{}, false, errors.New("normalization claim requires owner, valid version and positive lease")
	}
	for {
		claim, found, quarantined, err := s.claimNormalizationJobOnce(ctx, owner, version, lease, identityOnly)
		if err != nil {
			return NormalizationClaim{}, false, err
		}
		if quarantined {
			continue
		}
		return claim, found, nil
	}
}

func (s *Store) claimNormalizationJobOnce(ctx context.Context, owner string, version int, lease time.Duration, identityOnly bool) (claim NormalizationClaim, found bool, quarantined bool, claimErr error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return NormalizationClaim{}, false, false, fmt.Errorf("begin normalization claim: %w", err)
	}
	defer rollbackTx(ctx, tx, "normalization claim", &claimErr)
	if _, err := tx.Exec(ctx, `
		UPDATE normalization_jobs
		SET status = 'failed', lease_owner = '', lease_expires_at = NULL,
		    fencing_token = NULL, last_error = 'maximum attempts exhausted after lease expiry',
		    updated_at = now()
		WHERE status = 'running' AND lease_expires_at <= now() AND attempts >= max_attempts`); err != nil {
		return NormalizationClaim{}, false, false, fmt.Errorf("fail exhausted normalization jobs: %w", err)
	}
	err = tx.QueryRow(ctx, `
		SELECT raw_event_id, normalizer_version, attempts, max_attempts,
		       COALESCE(identity_operation_id, '00000000-0000-0000-0000-000000000000')
		FROM normalization_jobs
		WHERE (($2::boolean AND identity_operation_id IS NOT NULL) OR
		       (NOT $2::boolean AND normalizer_version = $1)) AND
		      ((status = 'queued' AND GREATEST(due_at, COALESCE(retry_at, due_at)) <= now()
		       AND attempts < max_attempts)
		   OR (status = 'running' AND lease_expires_at <= now() AND attempts < max_attempts))
		ORDER BY GREATEST(due_at, COALESCE(retry_at, due_at)), created_at
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, version, identityOnly).Scan(&claim.RawEventID, &claim.NormalizerVersion,
		&claim.Attempts, &claim.MaxAttempts, &claim.IdentityOperationID)
	if errors.Is(err, pgx.ErrNoRows) {
		if err := tx.Commit(ctx); err != nil {
			return NormalizationClaim{}, false, false, fmt.Errorf("commit empty normalization claim: %w", err)
		}
		return NormalizationClaim{}, false, false, nil
	}
	if err != nil {
		return NormalizationClaim{}, false, false, fmt.Errorf("select due normalization job: %w", err)
	}
	if err := loadRawEvent(ctx, tx, claim.RawEventID, &claim.Event); err != nil {
		if !errors.Is(err, ErrLegacyActorQuarantine) {
			return NormalizationClaim{}, false, false, err
		}
		if err := failNormalizationJobTx(ctx, tx, claim.RawEventID, claim.NormalizerVersion, LegacyActorQuarantineReason); err != nil {
			return NormalizationClaim{}, false, false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return NormalizationClaim{}, false, false, fmt.Errorf("commit quarantined normalization claim: %w", err)
		}
		return NormalizationClaim{}, false, true, nil
	}
	claim.Owner = owner
	claim.Token = uuid.New()
	err = tx.QueryRow(ctx, `
		UPDATE normalization_jobs
		SET status = 'running', attempts = attempts + 1, lease_owner = $3,
		    lease_expires_at = now() + ($4 * interval '1 microsecond'),
		    fencing_token = $5, updated_at = now()
		WHERE raw_event_id = $1 AND normalizer_version = $2
		RETURNING attempts, lease_expires_at`,
		claim.RawEventID, claim.NormalizerVersion, owner, lease.Microseconds(), claim.Token).
		Scan(&claim.Attempts, &claim.LeaseExpiry)
	if err != nil {
		return NormalizationClaim{}, false, false, fmt.Errorf("assign normalization lease: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return NormalizationClaim{}, false, false, fmt.Errorf("commit normalization claim: %w", err)
	}
	claim.LeaseExpiry = claim.LeaseExpiry.UTC()
	return claim, true, false, nil
}

// RenewNormalizationLease extends a live normalization claim.
func (s *Store) RenewNormalizationLease(ctx context.Context, claim NormalizationClaim, lease time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if lease <= 0 {
		return errors.New("normalization lease duration must be positive")
	}
	tag, err := s.db.Exec(ctx, `
		UPDATE normalization_jobs
		SET lease_expires_at = now() + ($3 * interval '1 microsecond'), updated_at = now()
		WHERE raw_event_id = $1 AND normalizer_version = $2
		  AND status = 'running' AND fencing_token = $4 AND lease_expires_at > now()`,
		claim.RawEventID, claim.NormalizerVersion, lease.Microseconds(), claim.Token)
	if err != nil {
		return fmt.Errorf("renew normalization lease: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("renew normalization lease: %w", ErrLeaseLost)
	}
	return nil
}

// CompleteNormalization atomically saves normalized actions and identity links.
func (s *Store) CompleteNormalization(ctx context.Context, claim NormalizationClaim, actions []event.Action) (completeErr error) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	seenActions := make(map[string]struct{}, len(actions))
	for _, action := range actions {
		if err := action.Validate(); err != nil {
			return fmt.Errorf("validate normalized action: %w", normalizer.Permanent(err))
		}
		if _, exists := seenActions[action.Key]; exists {
			return normalizer.Permanent(fmt.Errorf("duplicate normalized action key %q", action.Key))
		}
		seenActions[action.Key] = struct{}{}
		if err := validateActors(action.Actors); err != nil {
			return fmt.Errorf("validate normalized action actors: %w", normalizer.Permanent(err))
		}
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin normalized action persistence: %w", err)
	}
	defer rollbackTx(ctx, tx, "normalized action persistence", &completeErr)
	if err := lockEventIdentityChanges(ctx, tx); err != nil {
		return err
	}
	var activeVersion int
	var pendingOperationID uuid.UUID
	var pendingVersion int
	err = tx.QueryRow(ctx, `
		SELECT active_version, COALESCE(identity_operation_id, '00000000-0000-0000-0000-000000000000'),
		       COALESCE(pending_version, 0)
		FROM raw_event_normalization_state
		WHERE raw_event_id = $1 FOR UPDATE`, claim.RawEventID).Scan(&activeVersion, &pendingOperationID, &pendingVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		if _, err := tx.Exec(ctx, `
			INSERT INTO raw_event_normalization_state (raw_event_id, active_version)
			VALUES ($1, $2) ON CONFLICT (raw_event_id) DO NOTHING`,
			claim.RawEventID, claim.NormalizerVersion); err != nil {
			return fmt.Errorf("initialize active normalizer version: %w", err)
		}
		activeVersion = claim.NormalizerVersion
	} else if err != nil {
		return fmt.Errorf("load active normalizer version: %w", err)
	}
	activate := claim.NormalizerVersion >= activeVersion
	identityGeneration := claim.IdentityOperationID != uuid.Nil
	if !identityGeneration && pendingOperationID != uuid.Nil {
		return errors.New("identity normalization pending")
	}
	if identityGeneration && (pendingOperationID != claim.IdentityOperationID ||
		pendingVersion != claim.NormalizerVersion || !activate) {
		tag, err := tx.Exec(ctx, `
			UPDATE normalization_jobs
			SET status = 'canceled', lease_owner = '', lease_expires_at = NULL,
			    fencing_token = NULL, last_error = 'superseded identity normalization generation', updated_at = now()
			WHERE raw_event_id = $1 AND normalizer_version = $2
			  AND status = 'running' AND fencing_token = $3`,
			claim.RawEventID, claim.NormalizerVersion, claim.Token)
		if err != nil {
			return fmt.Errorf("cancel stale identity normalization: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return ErrLeaseLost
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit stale identity normalization cancellation: %w", err)
		}
		return nil
	}
	if activate && claim.NormalizerVersion > activeVersion {
		if _, err := tx.Exec(ctx, `
			UPDATE raw_event_normalization_state
			SET active_version = $2, updated_at = now()
			WHERE raw_event_id = $1`,
			claim.RawEventID, claim.NormalizerVersion); err != nil {
			return fmt.Errorf("advance active normalizer version: %w", err)
		}
	}
	var lockedEventID uuid.UUID
	var suppressed bool
	err = tx.QueryRow(ctx, `
		SELECT raw_event_id, EXISTS (SELECT 1 FROM privacy_derived_events WHERE raw_event_id = $1 AND exclusive_owner)
		FROM normalization_jobs
		WHERE raw_event_id = $1 AND normalizer_version = $2
		  AND status = 'running' AND fencing_token = $3 AND lease_expires_at > now()
		FOR UPDATE`, claim.RawEventID, claim.NormalizerVersion, claim.Token).Scan(&lockedEventID, &suppressed)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("complete normalization: %w", ErrLeaseLost)
	}
	if err != nil {
		return fmt.Errorf("lock normalization job: %w", err)
	}
	if suppressed {
		// Finish the lease and clear pending generations without recreating data.
		actions = nil
	}
	previousLinks := make(map[string][]personLink)
	rows, err := tx.Query(ctx, `
		SELECT ne.action_key, ep.person_id, ep.role, ep.identity_claim_id
		FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND (
			ne.is_current OR (
				$2::boolean AND ne.normalizer_version = (
					SELECT MAX(ne2.normalizer_version) FROM normalized_events ne2
					WHERE ne2.raw_event_id = ne.raw_event_id AND ne2.action_key = ne.action_key
				)
			)
		)
		AND NOT EXISTS (
			SELECT 1 FROM privacy_states ps
			WHERE ps.person_id = ep.person_id AND ps.takedown_at IS NOT NULL)
		ORDER BY ne.action_key, ep.person_id, ep.role
		FOR UPDATE OF ne`, claim.RawEventID, identityGeneration)
	if err != nil {
		return fmt.Errorf("load prior normalization links: %w", err)
	}
	for rows.Next() {
		var actionKey string
		var link personLink
		if err := rows.Scan(&actionKey, &link.personID, &link.role, &link.claimID); err != nil {
			rows.Close()
			return fmt.Errorf("scan prior normalization link: %w", err)
		}
		previousLinks[actionKey] = append(previousLinks[actionKey], link)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate prior normalization links: %w", err)
	}
	rows.Close()
	if activate {
		if _, err := tx.Exec(ctx, `
			UPDATE normalized_events SET is_current = false
			WHERE raw_event_id = $1 AND is_current`, claim.RawEventID); err != nil {
			return fmt.Errorf("mark prior actions non-current: %w", err)
		}
	}
	for _, action := range actions {
		var normalizedID uuid.UUID
		var occurredAt time.Time
		err := tx.QueryRow(ctx, `
			INSERT INTO normalized_events
				(id, raw_event_id, normalizer_version, action_key, kind, occurred_at,
				 project, title, url, is_current)
			VALUES ($1, $2, $3, $4, $5,
				COALESCE((SELECT occurred_at FROM normalized_events
				          WHERE raw_event_id = $2 AND action_key = $4
				          ORDER BY created_at, normalizer_version LIMIT 1), $6),
				$7, $8, $9, $10)
			ON CONFLICT (raw_event_id, normalizer_version, action_key)
			DO UPDATE SET kind = EXCLUDED.kind, project = EXCLUDED.project,
			              title = EXCLUDED.title, url = EXCLUDED.url, is_current = EXCLUDED.is_current
			RETURNING id, occurred_at`,
			uuid.New(), claim.RawEventID, claim.NormalizerVersion, action.Key,
			string(action.Kind), action.OccurredAt.UTC(), action.Project, action.Title, action.URL, activate).
			Scan(&normalizedID, &occurredAt)
		if err != nil {
			return fmt.Errorf("save normalized action %s: %w", action.Key, err)
		}
		links := make([]personLink, 0, len(action.Actors))
		actors := action.Actors
		usePrevious := actors == nil && !identityGeneration
		if identityGeneration && actors == nil {
			actors = claim.Event.Actors
		}
		if usePrevious {
			links = previousLinks[action.Key]
		} else {
			for _, actor := range actors {
				link, found, err := resolveActor(ctx, tx, actor)
				if err != nil {
					return fmt.Errorf("resolve normalized action actor: %w", err)
				}
				if found {
					links = append(links, link)
				}
			}
		}
		links = dropRedundantCoAuthors(links)
		if _, err := tx.Exec(ctx, "DELETE FROM event_people WHERE normalized_event_id = $1", normalizedID); err != nil {
			return fmt.Errorf("replace normalized event person links: %w", err)
		}
		for _, link := range links {
			if _, err := tx.Exec(ctx, `
				INSERT INTO event_people
					(normalized_event_id, person_id, role, occurred_at, identity_claim_id)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (normalized_event_id, person_id, role)
				DO UPDATE SET occurred_at = EXCLUDED.occurred_at,
				              identity_claim_id = EXCLUDED.identity_claim_id`,
				normalizedID, link.personID, link.role, occurredAt, link.claimID); err != nil {
				return fmt.Errorf("save normalized event person link: %w", err)
			}
		}
	}
	if identityGeneration {
		pendingTag, err := tx.Exec(ctx, `
			UPDATE raw_event_normalization_state
			SET active_version = $2, pending_version = NULL, identity_operation_id = NULL, updated_at = now()
			WHERE raw_event_id = $1 AND identity_operation_id = $3 AND pending_version = $4`,
			claim.RawEventID, claim.NormalizerVersion, claim.IdentityOperationID, claim.NormalizerVersion)
		if err != nil {
			return fmt.Errorf("clear identity normalization pending state: %w", err)
		}
		if pendingTag.RowsAffected() != 1 {
			return errors.New("identity normalization generation changed during completion")
		}
	}
	tag, err := tx.Exec(ctx, `
		UPDATE normalization_jobs
		SET status = 'succeeded', lease_owner = '', lease_expires_at = NULL,
		    fencing_token = NULL, retry_at = NULL, last_error = '', updated_at = now()
		WHERE raw_event_id = $1 AND normalizer_version = $2
		  AND status = 'running' AND fencing_token = $3`,
		claim.RawEventID, claim.NormalizerVersion, claim.Token)
	if err != nil {
		return fmt.Errorf("complete normalization job: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("complete normalization job: %w", ErrLeaseLost)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit normalized action persistence: %w", err)
	}
	return nil
}

// RetryNormalizationJob releases failed work with a due retry or marks it failed.
// Legacy actor quarantine is permanent until explicit remediation.
func (s *Store) RetryNormalizationJob(ctx context.Context, claim NormalizationClaim, cause error, retryAt time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if cause == nil {
		return errors.New("normalization retry requires a cause")
	}
	status := "queued"
	lastError := cause.Error()
	if errors.Is(cause, ErrLegacyActorQuarantine) {
		status = "failed"
		lastError = LegacyActorQuarantineReason
	} else if claim.Attempts >= claim.MaxAttempts {
		status = "failed"
	}
	tag, err := s.db.Exec(ctx, `
		UPDATE normalization_jobs
		SET status = $3, retry_at = CASE WHEN $3 = 'queued' THEN $4::timestamptz ELSE NULL END,
		    lease_owner = '', lease_expires_at = NULL, fencing_token = NULL,
		    last_error = $5, updated_at = now()
		WHERE raw_event_id = $1 AND normalizer_version = $2
		  AND status = 'running' AND fencing_token = $6 AND lease_expires_at > now()`,
		claim.RawEventID, claim.NormalizerVersion, status, retryAt.UTC(), lastError, claim.Token)
	if err != nil {
		return fmt.Errorf("retry normalization job: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("retry normalization job: %w", ErrLeaseLost)
	}
	return nil
}

// FailNormalizationJob permanently fails work that cannot be handled by the
// configured normalizer registry or requires explicit remediation.
func (s *Store) FailNormalizationJob(ctx context.Context, claim NormalizationClaim, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if reason == "" {
		return errors.New("normalization failure reason is required")
	}
	tag, err := s.db.Exec(ctx, `
		UPDATE normalization_jobs
		SET status = 'failed', lease_owner = '', lease_expires_at = NULL,
		    fencing_token = NULL, retry_at = NULL, last_error = $3, updated_at = now()
		WHERE raw_event_id = $1 AND normalizer_version = $2
		  AND status = 'running' AND fencing_token = $4 AND lease_expires_at > now()`,
		claim.RawEventID, claim.NormalizerVersion, reason, claim.Token)
	if err != nil {
		return fmt.Errorf("fail normalization job: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("fail normalization job: %w", ErrLeaseLost)
	}
	return nil
}

func failNormalizationJobTx(ctx context.Context, tx pgx.Tx, rawEventID uuid.UUID, version int, reason string) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version, status, last_error)
		VALUES ($1, $2, 'failed', $3)
		ON CONFLICT (raw_event_id, normalizer_version) DO UPDATE SET
			status = 'failed', lease_owner = '', lease_expires_at = NULL,
			fencing_token = NULL, retry_at = NULL, last_error = EXCLUDED.last_error,
			updated_at = now()`, rawEventID, version, reason); err != nil {
		return fmt.Errorf("quarantine normalization job: %w", err)
	}
	return nil
}

// QueueRenormalization adds a bounded batch of raw events for a new normalizer version.
// Quarantined events are skipped until an operator explicitly remediates them.
func (s *Store) QueueRenormalization(ctx context.Context, version int, after uuid.UUID, limit int) (last uuid.UUID, done bool, queueErr error) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	if version < 1 || limit < 1 || limit > 1000 {
		return uuid.Nil, false, errors.New("renormalization requires a positive version and a batch limit from 1 to 1000")
	}
	rows, err := s.db.Query(ctx,
		`SELECT id FROM raw_events WHERE id > $1 AND NOT EXISTS (
		    SELECT 1 FROM privacy_commit_versions v WHERE v.raw_event_id = raw_events.id)
		 ORDER BY id LIMIT $2`,
		after, limit+1)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("select raw events for renormalization: %w", err)
	}
	defer rows.Close()
	rawEventIDs := make([]uuid.UUID, 0, limit+1)
	for rows.Next() {
		var rawEventID uuid.UUID
		if err := rows.Scan(&rawEventID); err != nil {
			return uuid.Nil, false, fmt.Errorf("scan raw event for renormalization: %w", err)
		}
		rawEventIDs = append(rawEventIDs, rawEventID)
	}
	if err := rows.Err(); err != nil {
		return uuid.Nil, false, fmt.Errorf("iterate raw events for renormalization: %w", err)
	}
	rows.Close()
	done = len(rawEventIDs) <= limit
	if !done {
		rawEventIDs = rawEventIDs[:limit]
	}
	if len(rawEventIDs) == 0 {
		return uuid.Nil, true, nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("begin renormalization enqueue: %w", err)
	}
	defer rollbackTx(ctx, tx, "renormalization enqueue", &queueErr)
	for _, rawEventID := range rawEventIDs {
		if _, err := tx.Exec(ctx, `
			INSERT INTO normalization_jobs (raw_event_id, normalizer_version)
			SELECT $1, $2
			WHERE NOT EXISTS (
				SELECT 1 FROM normalization_jobs quarantine
				WHERE quarantine.raw_event_id = $1 AND quarantine.status = 'failed'
				  AND quarantine.last_error = $3
			)
			ON CONFLICT (raw_event_id, normalizer_version) DO NOTHING`,
			rawEventID, version, LegacyActorQuarantineReason); err != nil {
			return uuid.Nil, false, fmt.Errorf("enqueue raw event %s for renormalization: %w", rawEventID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, false, fmt.Errorf("commit renormalization enqueue: %w", err)
	}
	return rawEventIDs[len(rawEventIDs)-1], done, nil
}

func loadRawEvent(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, rawEventID uuid.UUID, raw *event.RawEvent) error {
	var occurredAt *time.Time
	var actorJSON []byte
	err := q.QueryRow(ctx, `
		SELECT forge_instance_id, source_key, external_id, kind, occurred_at,
		       payload, payload_schema_version, actor_keys
		FROM raw_events WHERE id = $1`, rawEventID).Scan(
		&raw.ForgeInstanceID, &raw.Source, &raw.ExternalID, &raw.Kind, &occurredAt,
		&raw.Payload, &raw.PayloadSchemaVersion, &actorJSON)
	if err != nil {
		return fmt.Errorf("load raw event %s: %w", rawEventID, err)
	}
	if occurredAt != nil {
		value := occurredAt.UTC()
		raw.OccurredAt = &value
	}
	trimmedActors := bytes.TrimSpace(actorJSON)
	if bytes.Equal(trimmedActors, []byte("null")) {
		raw.Actors = nil
		return nil
	}
	if len(trimmedActors) == 0 || trimmedActors[0] != '[' {
		return fmt.Errorf("%w: stored actor keys are not an array", ErrLegacyActorQuarantine)
	}
	if err := json.Unmarshal(actorJSON, &raw.Actors); err != nil {
		return fmt.Errorf("%w: decode stored actor keys: %v", ErrLegacyActorQuarantine, err)
	}
	if len(raw.Actors) == 0 {
		return nil
	}
	var provider string
	if err := q.QueryRow(ctx, "SELECT provider FROM forge_instances WHERE id = $1", raw.ForgeInstanceID).Scan(&provider); err != nil {
		return fmt.Errorf("load raw event forge provider: %w", err)
	}
	if err := validateStoredActors(raw, provider); err != nil {
		return fmt.Errorf("%w: %v", ErrLegacyActorQuarantine, err)
	}
	return nil
}

func validateStoredActors(raw *event.RawEvent, provider string) error {
	if err := validateActors(raw.Actors); err != nil {
		return err
	}
	for _, actor := range raw.Actors {
		if actor.Key.IdentityKey.Kind != identity.KindEmail &&
			actor.Key.ForgeInstanceID != nil && *actor.Key.ForgeInstanceID != raw.ForgeInstanceID {
			return errors.New("stored actor forge instance does not match the raw event")
		}
		if _, err := identity.Normalize(provider, actor.Key.IdentityKey.Kind, actor.Key.IdentityKey.Value); err != nil {
			return fmt.Errorf("normalize stored actor identity: %w", err)
		}
	}
	return nil
}

type actorResolver interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// dropRedundantCoAuthors removes co-author links for people who also have an
// author link, since separate scans can report both roles for one commit.
func dropRedundantCoAuthors(links []personLink) []personLink {
	authors := make(map[uuid.UUID]bool, len(links))
	for _, link := range links {
		if link.role == "author" {
			authors[link.personID] = true
		}
	}
	kept := make([]personLink, 0, len(links))
	for _, link := range links {
		if link.role != "co_author" || !authors[link.personID] {
			kept = append(kept, link)
		}
	}
	return kept
}

type personLink struct {
	personID uuid.UUID
	role     string
	claimID  uuid.UUID
}

func resolveActor(ctx context.Context, q actorResolver, actor event.Actor) (personLink, bool, error) {
	var provider string
	if actor.Key.ForgeInstanceID != nil {
		if err := q.QueryRow(ctx, "SELECT provider FROM forge_instances WHERE id = $1",
			*actor.Key.ForgeInstanceID).Scan(&provider); err != nil {
			return personLink{}, false, fmt.Errorf("load actor forge provider: %w", err)
		}
	}
	normalized, err := identity.Normalize(provider, actor.Key.IdentityKey.Kind, actor.Key.IdentityKey.Value)
	if err != nil {
		return personLink{}, false, fmt.Errorf("normalize actor identity: %w", normalizer.Permanent(err))
	}
	var result personLink
	if actor.Key.ForgeInstanceID == nil {
		err = q.QueryRow(ctx, `
			SELECT ia.person_id, ia.claim_id
			FROM identity_keys ik
			JOIN identity_assignments ia ON ia.identity_key_id = ik.id
			WHERE ik.forge_instance_id IS NULL AND ik.kind = $1 AND ik.normalized_value = $2
			  AND NOT EXISTS (
				SELECT 1 FROM privacy_states ps
				WHERE ps.person_id = ia.person_id AND ps.takedown_at IS NOT NULL)`,
			actor.Key.IdentityKey.Kind, normalized).Scan(&result.personID, &result.claimID)
	} else {
		err = q.QueryRow(ctx, `
			SELECT ia.person_id, ia.claim_id
			FROM identity_keys ik
			JOIN identity_assignments ia ON ia.identity_key_id = ik.id
			WHERE ik.forge_instance_id = $1 AND ik.kind = $2 AND ik.normalized_value = $3
			  AND NOT EXISTS (
				SELECT 1 FROM privacy_states ps
				WHERE ps.person_id = ia.person_id AND ps.takedown_at IS NOT NULL)`,
			*actor.Key.ForgeInstanceID, actor.Key.IdentityKey.Kind, normalized).
			Scan(&result.personID, &result.claimID)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return personLink{}, false, nil
	}
	if err != nil {
		return personLink{}, false, fmt.Errorf("resolve assigned actor identity: %w", err)
	}
	result.role = actor.Role
	return result, true, nil
}

func validateActors(actors []event.Actor) error {
	seen := make(map[string]struct{}, len(actors))
	for _, actor := range actors {
		if actor.Role == "" {
			return errors.New("actor role is required")
		}
		if err := actor.Key.Validate(); err != nil {
			return err
		}
		key := string(actor.Key.IdentityKey.Kind) + "\x00" + actor.Key.IdentityKey.Value +
			"\x00" + actor.Role
		if actor.Key.ForgeInstanceID != nil {
			key += "\x00" + actor.Key.ForgeInstanceID.String()
		}
		if _, ok := seen[key]; ok {
			return fmt.Errorf("duplicate actor role %q", actor.Role)
		}
		seen[key] = struct{}{}
	}
	return nil
}
