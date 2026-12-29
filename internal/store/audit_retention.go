// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ExecuteIdentityOperation holds the identity and person locks until the
// safe result has been written.
func retainAuditTx(ctx context.Context, tx pgx.Tx, op *IdentityOperation, version int64, limit int) (string, error) {
	if op.Kind != IdentityOperationDelete || limit < 1 || limit > 100 {
		return "", errors.New("invalid audit retention operation")
	}
	var outcome string
	var current *int64
	var expire, shared bool
	err := tx.QueryRow(ctx, `
		SELECT d.policy_version, d.outcome,
		    coalesce(l.audit_due <= statement_timestamp(),false)
		        AND EXISTS (SELECT 1 FROM privacy_raw_batches WHERE person_id = $1 AND complete),
		    EXISTS (SELECT 1 FROM identity_operations
		            WHERE target_person_id = $1 OR (person_id = $1 AND
		                  (target_person_id IS NOT NULL OR kind IN ('merge','split'))))
		FROM privacy_raw_deadlines d LEFT JOIN privacy_ledger l USING (person_id,policy_version)
		WHERE d.person_id = $1`, op.PersonID).Scan(&current, &outcome, &expire, &shared)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("check audit deadlines: %w", err)
	}
	if current == nil || *current != version {
		return "", ErrIdentityConflict
	}
	if outcome != "due" {
		return outcome, nil
	}
	stage, result := "minimize", "audit_minimized"
	// Shared identity history can include claims and renames of moved
	// keys. Use the same conservative scope for dependencies and paging.
	var kinds []string
	if shared {
		kinds = []string{IdentityOperationTakedown, IdentityOperationRetention, IdentityOperationRedact,
			IdentityOperationDelete, IdentityOperationDeletionCheck, IdentityOperationExport, IdentityOperationDownload}
	}
	// Never clear timestamps still needed for pending normalization coverage.
	if expire {
		stage, result = "expire", "audit_expired"
		var review bool
		err = tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM identity_operations o WHERE o.person_id = $1
			    AND o.target_person_id IS NULL AND ($2::text[] IS NULL OR o.kind = ANY($2)) AND (
			    EXISTS (SELECT 1 FROM normalization_jobs WHERE identity_operation_id = o.id)
			    OR EXISTS (SELECT 1 FROM raw_event_normalization_state WHERE identity_operation_id = o.id)
			    OR EXISTS (SELECT 1 FROM privacy_exports WHERE operation_id = o.id)))`, op.PersonID, kinds).Scan(&review)
		if err != nil {
			return "", fmt.Errorf("check audit dependencies: %w", err)
		}
		if review {
			return "review_required", nil
		}
	}
	// Include this attempt in addition to the bounded page. Otherwise each
	// sweep creates another unprocessed record and a one-row page never ends.
	tag, err := tx.Exec(ctx, `
		WITH head AS (
		    UPDATE privacy_installation SET revision = revision + 1 RETURNING installation_id,revision
		)
		INSERT INTO privacy_audit_batches (installation_id,revision,person_id,policy_version,operation_id,stage)
		SELECT installation_id,revision,$1,$2,$3,$4 FROM head`, op.PersonID, version, op.ID, stage)
	if err != nil {
		return "", fmt.Errorf("record audit batch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return "", errors.New("missing privacy installation")
	}
	tag, err = tx.Exec(ctx, `
		WITH page AS (
		    SELECT id FROM identity_operations
		    WHERE person_id = $1 AND id <> $2 AND target_person_id IS NULL
		      AND ($6::text[] IS NULL OR kind = ANY($6))
		      AND CASE WHEN $3 THEN created_at IS NOT NULL ELSE key_fingerprint IS NULL END
		    ORDER BY created_at,id LIMIT $4
		), changed AS (
		    UPDATE identity_operations SET
		        key_fingerprint = coalesce(key_fingerprint, privacy_operation_key(person_id,idempotency_key)),
		        idempotency_key = NULL, evidence = NULL,
		        actor = CASE WHEN NOT $3 THEN encode(privacy_fingerprint(person_id,'actor',actor),'hex') END,
		        request_id = CASE WHEN NOT $3 THEN encode(privacy_fingerprint(person_id,'request',request_id),'hex') END,
		        created_at = CASE WHEN NOT $3 THEN created_at END
		    WHERE person_id = $1 AND target_person_id IS NULL AND (id = $2 OR id IN (SELECT id FROM page))
		    RETURNING id
		), released AS (
		    DELETE FROM privacy_held_names WHERE operation_id IN (SELECT id FROM changed)
		)
		INSERT INTO privacy_audit_dispositions (operation_id,stage,audit_id)
		SELECT $2,$5,id FROM changed`, op.PersonID, op.ID, expire, limit, stage, kinds)
	if err != nil {
		return "", fmt.Errorf("apply audit retention: %w", err)
	}
	if tag.RowsAffected() == int64(limit)+1 {
		return "more", nil
	}
	// Never report completion while shared records remain.
	if shared {
		return "review_required", nil
	}
	// With no prior records left, only the new attempt needed minimization.
	// A fresh key cannot bring the expiration deadline forward.
	if !expire && tag.RowsAffected() == 1 {
		return "early", nil
	}
	return result, nil
}
