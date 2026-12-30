// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// DeletionRequest binds one batch to the operator's observed retention policy.
// The caller cannot select a stage, clock or batch size.
type DeletionRequest DeletionCheckRequest

// DeletionReceipt is the safe result retained after audit expiration.
type DeletionReceipt struct {
	OperationID uuid.UUID `json:"operation_id"`
	Outcome     string    `json:"outcome"`
}

// AdvancePrivacyDeletion runs one bounded batch for an authenticated operator.
// The caller must authenticate the operator and explicitly enable deletion.
func (s *Store) AdvancePrivacyDeletion(ctx context.Context, op IdentityOperationInput, req DeletionRequest) (DeletionReceipt, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	req.Reason = strings.TrimSpace(req.Reason)
	if req.ExpectedVersion < 1 || req.Reason == "" || len(req.Reason) > 500 || strings.ContainsRune(req.Reason, 0) ||
		op.PersonID == uuid.Nil || op.TargetPersonID != uuid.Nil || (op.Kind != "" && op.Kind != IdentityOperationDelete) ||
		strings.TrimSpace(op.Actor) == "" || strings.TrimSpace(op.RequestID) == "" {
		return DeletionReceipt{}, false, ErrInvalidRetention
	}
	request, err := json.Marshal(req)
	if err != nil {
		return DeletionReceipt{}, false, fmt.Errorf("encode deletion request: %w", err)
	}
	op.Kind, op.Request, op.Evidence = IdentityOperationDelete, request, request
	result, err := s.ExecuteIdentityOperation(ctx, op, func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
		outcome, err := advanceDeletionTx(ctx, tx, operation, req.ExpectedVersion, 100)
		if err != nil {
			return nil, err
		}
		// Raw exhaustion still leaves the audit work due at the raw deadline.
		// Never tell a scheduler to pause before that work has finished.
		switch outcome {
		case "raw_complete":
			outcome = "more"
		case "audit_minimized":
			outcome = "raw_complete"
		case "audit_expired":
			outcome = "complete"
		}
		receipt := DeletionReceipt{OperationID: operation.ID, Outcome: outcome}
		if !receipt.validFor(operation.ID) {
			return nil, errors.New("invalid deletion outcome")
		}
		return json.Marshal(receipt)
	})
	if err != nil {
		return DeletionReceipt{}, false, err
	}
	var receipt DeletionReceipt
	if err := json.Unmarshal(result.Operation.Result, &receipt); err != nil {
		return DeletionReceipt{}, false, fmt.Errorf("decode deletion receipt: %w", err)
	}
	if !receipt.validFor(result.Operation.ID) {
		return DeletionReceipt{}, false, errors.New("invalid deletion receipt")
	}
	return receipt, result.Replayed, nil
}

func (r DeletionReceipt) validFor(id uuid.UUID) bool {
	switch r.Outcome {
	case "held", "early", "more", "derived_complete", "raw_complete", "complete", "review_required":
		return r.OperationID == id && id != uuid.Nil
	default:
		return false
	}
}

// advanceDeletionTx selects one bounded stage under ExecuteIdentityOperation's
// identity and person locks. Each stage checks its own deadline before
// writing, including after waiting for locks.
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
