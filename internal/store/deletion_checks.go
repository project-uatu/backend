// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// DeletionCheckRequest binds an operator's observation to a policy version.
type DeletionCheckRequest struct {
	ExpectedVersion int64  `json:"expected_version"`
	Reason          string `json:"reason"`
}

// DeletionCheck is a recorded observation, never authorization to erase data.
type DeletionCheck struct {
	OperationID uuid.UUID  `json:"operation_id"`
	Version     int64      `json:"version"`
	CheckedAt   time.Time  `json:"checked_at"`
	Outcome     string     `json:"outcome"`
	NextCheckAt *time.Time `json:"next_check_at,omitempty"`
}

// CheckPrivacyDeletion serializes with holds and retention edits. Replays skip
// the schedule query so the result remains stable across time and policy changes.
func (s *Store) CheckPrivacyDeletion(ctx context.Context, op IdentityOperationInput, req DeletionCheckRequest) (DeletionCheck, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	req.Reason = strings.TrimSpace(req.Reason)
	if req.ExpectedVersion < 1 || req.Reason == "" || len(req.Reason) > 500 || strings.ContainsRune(req.Reason, 0) ||
		op.PersonID == uuid.Nil || op.TargetPersonID != uuid.Nil || (op.Kind != "" && op.Kind != IdentityOperationDeletionCheck) {
		return DeletionCheck{}, false, ErrInvalidRetention
	}
	request, err := json.Marshal(req)
	if err != nil {
		return DeletionCheck{}, false, fmt.Errorf("encode deletion check: %w", err)
	}
	op.Kind, op.Request, op.Evidence = IdentityOperationDeletionCheck, request, request
	result, err := s.ExecuteIdentityOperation(ctx, op, func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
		check := DeletionCheck{OperationID: operation.ID}
		var version *int64
		err := tx.QueryRow(ctx, `
			SELECT policy_version, checked_at, outcome, next_check_at
			FROM privacy_deletion_schedule WHERE person_id = $1`, operation.PersonID).
			Scan(&version, &check.CheckedAt, &check.Outcome, &check.NextCheckAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, fmt.Errorf("read deletion schedule: %w", err)
		}
		if version == nil || *version != req.ExpectedVersion {
			return nil, ErrIdentityConflict
		}
		check.Version = *version
		check.CheckedAt = check.CheckedAt.UTC()
		if check.NextCheckAt != nil {
			utc := check.NextCheckAt.UTC()
			check.NextCheckAt = &utc
		}
		return json.Marshal(check)
	})
	if err != nil {
		return DeletionCheck{}, false, err
	}
	var check DeletionCheck
	if err := json.Unmarshal(result.Operation.Result, &check); err != nil {
		return DeletionCheck{}, false, fmt.Errorf("decode deletion check: %w", err)
	}
	return check, result.Replayed, nil
}
