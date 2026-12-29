// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// advanceDeletionTx selects one bounded stage under ExecuteIdentityOperation's
// identity and person locks. Only the disposable drills invoke it. Each stage
// checks its own deadline before writing, including after waiting for locks.
func advanceDeletionTx(ctx context.Context, tx pgx.Tx, op *IdentityOperation, version int64, limit int) (string, error) {
	if op.Kind != IdentityOperationDelete || op.TargetPersonID != uuid.Nil || version < 1 || limit < 1 || limit > 100 {
		return "", ErrInvalidRetention
	}
	// Match recovery's per-person stage order, including partial batches.
	// A hold and release can change the policy after a completion receipt.
	var current *int64
	var outcome string
	var derived, raw, inconsistent bool
	err := tx.QueryRow(ctx, `
		SELECT p.policy_version, p.outcome, d.complete IS TRUE, r.complete IS TRUE,
		       EXISTS (SELECT 1 FROM privacy_raw_batches b WHERE b.person_id = p.person_id
		               AND (d.revision IS NULL OR b.revision <= d.revision))
		       OR EXISTS (SELECT 1 FROM privacy_audit_batches a WHERE a.person_id = p.person_id
		                  AND (d.revision IS NULL OR a.revision <= d.revision
		                       OR (a.stage = 'expire' AND (r.revision IS NULL OR a.revision <= r.revision))))
		FROM privacy_deletion_deadlines p
		LEFT JOIN privacy_derived_batches d ON d.person_id = p.person_id AND d.complete
		LEFT JOIN privacy_raw_batches r ON r.person_id = p.person_id AND r.complete
		WHERE p.person_id = $1`, op.PersonID).Scan(&current, &outcome, &derived, &raw, &inconsistent)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return "", ErrNotFound
	case err != nil:
		return "", fmt.Errorf("read deletion progress: %w", err)
	case current == nil || *current != version:
		return "", ErrIdentityConflict
	case outcome == "held":
		return "held", nil
	case inconsistent:
		return "review_required", nil
	case outcome != "due":
		return outcome, nil
	case !derived:
		return cleanupDerivedTx(ctx, tx, op, version, limit)
	case !raw:
		return eraseRawTx(ctx, tx, op, version, limit)
	default:
		return retainAuditTx(ctx, tx, op, version, limit)
	}
}
