// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/identity"
)

const identityOperationEventFilter = `
FROM raw_events re
JOIN raw_event_actor_keys actor ON actor.raw_event_id = re.id
WHERE actor.kind = $1 AND actor.normalized_value = $2
  AND ($3::uuid IS NULL OR actor.forge_instance_id = $3)
  AND NOT EXISTS (
      SELECT 1 FROM normalization_jobs quarantine
      WHERE quarantine.raw_event_id = re.id AND quarantine.status = 'failed'
        AND quarantine.last_error = $4)`

// queueIdentityOperationRenormalization queues a new generation for every raw
// event affected by an identity key. Current associations are hidden while the
// replacement is pending; raw events and actor evidence are never changed.
func queueIdentityOperationRenormalization(
	ctx context.Context, tx pgx.Tx, operation *IdentityOperation,
	kind identity.Kind, normalized string, forgeInstanceID *uuid.UUID,
) error {
	if operation == nil || operation.ID == uuid.Nil || operation.NormalizerVersion < 1 {
		return errors.New("identity normalization requires an operation and positive generation")
	}
	if err := (identity.Key{Kind: kind, Value: normalized}).Validate(); err != nil {
		return fmt.Errorf("validate identity normalization key: %w", err)
	}
	if kind == identity.KindEmail && forgeInstanceID != nil {
		return errors.New("email identity normalization must be global")
	}
	if kind != identity.KindEmail && forgeInstanceID == nil {
		return errors.New("forge identity normalization requires an instance")
	}
	var forge any
	if forgeInstanceID != nil {
		forge = *forgeInstanceID
	}
	args := []any{string(kind), normalized, forge, LegacyActorQuarantineReason, operation.NormalizerVersion, operation.ID}
	if _, err := tx.Exec(ctx, `
		INSERT INTO raw_event_normalization_state
			(raw_event_id, active_version, pending_version, identity_operation_id)
		SELECT re.id,
		       COALESCE((SELECT state.active_version FROM raw_event_normalization_state state
		                 WHERE state.raw_event_id = re.id), 1),
		       $5, $6
		`+identityOperationEventFilter+`
		ON CONFLICT (raw_event_id) DO UPDATE SET
			pending_version = EXCLUDED.pending_version,
			identity_operation_id = EXCLUDED.identity_operation_id,
			updated_at = now()`, args...); err != nil {
		return fmt.Errorf("mark identity normalization pending: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE normalized_events SET is_current = false
		WHERE is_current AND raw_event_id IN (
			SELECT re.id `+identityOperationEventFilter+`)`, args[:4]...); err != nil {
		return fmt.Errorf("hide associations pending identity normalization: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version, identity_operation_id)
		SELECT re.id, $5, $6 `+identityOperationEventFilter+`
		ON CONFLICT (raw_event_id, normalizer_version) DO UPDATE SET
			status = 'queued', due_at = now(), retry_at = NULL, attempts = 0,
			lease_owner = '', lease_expires_at = NULL, fencing_token = NULL,
			last_error = '', updated_at = now(), identity_operation_id = EXCLUDED.identity_operation_id`,
		args...); err != nil {
		return fmt.Errorf("queue identity normalization: %w", err)
	}
	return nil
}

// identityPendingCoverageCTE exposes pending identity replacements as coverage
// gaps. It includes both the operation's person and any people linked to the
// affected raw events, and disappears when the matching generation completes.
const identityPendingCoverageCTE = `
WITH pending_identity_gaps AS (
    SELECT DISTINCT person_id, forge_instance_id, source_key, range_start, range_end,
           status, gap_reason, coverage_scope, recorded_at
    FROM (
        SELECT io.person_id AS person_id, re.forge_instance_id, re.source_key,
               COALESCE(re.occurred_at, io.created_at) AS range_start,
               COALESCE(re.occurred_at + interval '1 microsecond', io.created_at + interval '1 microsecond') AS range_end,
               'gap' AS status, 'identity re-normalization pending' AS gap_reason,
               'identity' AS coverage_scope, io.created_at AS recorded_at
        FROM raw_event_normalization_state state
        JOIN identity_operations io ON io.id = state.identity_operation_id
        JOIN raw_events re ON re.id = state.raw_event_id
        WHERE state.pending_version IS NOT NULL
        UNION
        SELECT ep.person_id, re.forge_instance_id, re.source_key,
               COALESCE(re.occurred_at, io.created_at) AS range_start,
               COALESCE(re.occurred_at + interval '1 microsecond', io.created_at + interval '1 microsecond') AS range_end,
               'gap' AS status, 'identity re-normalization pending' AS gap_reason,
               'identity' AS coverage_scope, io.created_at AS recorded_at
        FROM raw_event_normalization_state state
        JOIN identity_operations io ON io.id = state.identity_operation_id
        JOIN raw_events re ON re.id = state.raw_event_id
        JOIN normalized_events ne ON ne.raw_event_id = re.id
        JOIN event_people ep ON ep.normalized_event_id = ne.id
        WHERE state.pending_version IS NOT NULL AND ep.person_id IS NOT NULL
    ) gaps
)
`
