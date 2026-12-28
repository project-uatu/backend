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

// Privacy state survives collection cancellation. The caller must serialize
// with takedown before checking it (identity lock or a lock on the person).
func checkPersonAvailable(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	var hidden bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM privacy_states WHERE person_id = $1 AND takedown_at IS NOT NULL
	)`, id).Scan(&hidden); err != nil {
		return fmt.Errorf("check person privacy state: %w", err)
	}
	if hidden {
		return ErrNotFound
	}
	return nil
}

// Lock first, then check in a fresh read-committed snapshot. A takedown
// waiting on this transaction will see and cancel any jobs it enqueues.
func lockAvailablePerson(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	if _, err := tx.Exec(ctx, `SELECT id FROM persons WHERE id = $1 FOR KEY SHARE`, id); err != nil {
		return fmt.Errorf("lock person for collection: %w", err)
	}
	return checkPersonAvailable(ctx, tx, id)
}

// ErrExpiredHold indicates a new operation supplied a hold in the past.
var ErrExpiredHold = errors.New("legal hold must be in the future")

// PrivacyRetentionPolicy contains retention periods in days. Zero fields use
// the ADR 0018 defaults when a submission omits them.
type PrivacyRetentionPolicy struct {
	RawDays     int `json:"raw_days"`
	DerivedDays int `json:"derived_days"`
	AuditDays   int `json:"audit_days"`
	BackupDays  int `json:"backup_days"`
}

func defaultPrivacyRetentionPolicy() PrivacyRetentionPolicy {
	return PrivacyRetentionPolicy{RawDays: 90, DerivedDays: 30, AuditDays: 365, BackupDays: 35}
}

func normalizePrivacyRetentionPolicy(input *PrivacyRetentionPolicy) (PrivacyRetentionPolicy, error) {
	policy := defaultPrivacyRetentionPolicy()
	if input != nil {
		if input.RawDays != 0 {
			policy.RawDays = input.RawDays
		}
		if input.DerivedDays != 0 {
			policy.DerivedDays = input.DerivedDays
		}
		if input.AuditDays != 0 {
			policy.AuditDays = input.AuditDays
		}
		if input.BackupDays != 0 {
			policy.BackupDays = input.BackupDays
		}
	}
	if policy.RawDays <= 0 || policy.DerivedDays <= 0 || policy.AuditDays <= 0 || policy.BackupDays <= 0 ||
		policy.RawDays > 36500 || policy.DerivedDays > 36500 || policy.AuditDays > 36500 || policy.BackupDays > 36500 {
		return PrivacyRetentionPolicy{}, errors.New("privacy retention periods must be positive and at most 36500 days")
	}
	return policy, nil
}

// PrivacyTakedownInput describes an authenticated takedown operation.
type PrivacyTakedownInput struct {
	Operation       IdentityOperationInput
	PersonID        uuid.UUID
	Reason          string
	LegalHoldUntil  *time.Time
	RetentionPolicy *PrivacyRetentionPolicy
}

// PrivacyTakedownResult is the safe public result of a takedown.
type PrivacyTakedownResult struct {
	OperationID    uuid.UUID  `json:"operation_id"`
	PersonID       uuid.UUID  `json:"person_id"`
	TakedownAt     time.Time  `json:"takedown_at"`
	DeletionState  string     `json:"deletion_state"`
	LegalHoldUntil *time.Time `json:"legal_hold_until,omitempty"`
}

// ExecutePrivacyTakedown stops collection and hides current derived associations
// while preserving raw evidence and prior claims for the retention policy.
func (s *Store) ExecutePrivacyTakedown(ctx context.Context, input PrivacyTakedownInput) (PrivacyTakedownResult, bool, error) {
	if input.PersonID == uuid.Nil {
		return PrivacyTakedownResult{}, false, errors.New("privacy takedown requires a person")
	}
	input.Reason = strings.TrimSpace(input.Reason)
	if input.Reason == "" || len(input.Reason) > 500 {
		return PrivacyTakedownResult{}, false, errors.New("privacy takedown requires a reason of at most 500 bytes")
	}
	policy, err := normalizePrivacyRetentionPolicy(input.RetentionPolicy)
	if err != nil {
		return PrivacyTakedownResult{}, false, err
	}
	if input.Operation.Kind != "" && input.Operation.Kind != IdentityOperationTakedown {
		return PrivacyTakedownResult{}, false, errors.New("privacy takedown operation kind must be takedown")
	}
	if input.Operation.TargetPersonID != uuid.Nil {
		return PrivacyTakedownResult{}, false, errors.New("privacy takedown cannot have a target person")
	}
	input.Operation.Kind = IdentityOperationTakedown
	if input.Operation.PersonID == uuid.Nil {
		input.Operation.PersonID = input.PersonID
	}
	if input.Operation.PersonID != input.PersonID {
		return PrivacyTakedownResult{}, false, errors.New("privacy takedown operation person does not match the request")
	}
	canonicalRequest, err := json.Marshal(struct {
		PersonID        uuid.UUID              `json:"person_id"`
		Reason          string                 `json:"reason"`
		LegalHoldUntil  *time.Time             `json:"legal_hold_until,omitempty"`
		RetentionPolicy PrivacyRetentionPolicy `json:"retention_policy"`
	}{PersonID: input.PersonID, Reason: input.Reason, LegalHoldUntil: input.LegalHoldUntil, RetentionPolicy: policy})
	if err != nil {
		return PrivacyTakedownResult{}, false, fmt.Errorf("encode privacy takedown request: %w", err)
	}
	input.Operation.Request = canonicalRequest
	operationResult, err := s.ExecuteIdentityOperation(ctx, input.Operation,
		func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
			result, err := takedownPersonTx(ctx, tx, input, policy, operation)
			if err != nil {
				return nil, err
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				return nil, fmt.Errorf("encode privacy takedown result: %w", err)
			}
			return encoded, nil
		})
	if err != nil {
		return PrivacyTakedownResult{}, false, err
	}
	var result PrivacyTakedownResult
	if err := json.Unmarshal(operationResult.Operation.Result, &result); err != nil {
		return PrivacyTakedownResult{}, false, fmt.Errorf("decode privacy takedown result: %w", err)
	}
	return result, operationResult.Replayed, nil
}

func takedownPersonTx(ctx context.Context, tx pgx.Tx, input PrivacyTakedownInput, policy PrivacyRetentionPolicy, operation *IdentityOperation) (PrivacyTakedownResult, error) {
	if input.LegalHoldUntil != nil && !input.LegalHoldUntil.After(operation.CreatedAt) {
		return PrivacyTakedownResult{}, ErrExpiredHold
	}
	var existingTakedown *time.Time
	err := tx.QueryRow(ctx, `SELECT takedown_at FROM privacy_states WHERE person_id = $1 FOR UPDATE`, input.PersonID).Scan(&existingTakedown)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return PrivacyTakedownResult{}, fmt.Errorf("load privacy state: %w", err)
	}
	if existingTakedown != nil {
		return PrivacyTakedownResult{}, fmt.Errorf("%w: person is already taken down", ErrIdentityConflict)
	}
	if err := mergeCancelCollection(ctx, tx, input.PersonID); err != nil {
		return PrivacyTakedownResult{}, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE normalized_events SET is_current = false
		WHERE is_current AND raw_event_id IN (
			SELECT ne.raw_event_id FROM normalized_events ne
			JOIN event_people ep ON ep.normalized_event_id = ne.id
			WHERE ep.person_id = $1)`, input.PersonID); err != nil {
		return PrivacyTakedownResult{}, fmt.Errorf("hide associations for takedown: %w", err)
	}
	policyJSON, err := json.Marshal(policy)
	if err != nil {
		return PrivacyTakedownResult{}, fmt.Errorf("encode privacy retention policy: %w", err)
	}
	var takedownAt time.Time
	if err := tx.QueryRow(ctx, `
		INSERT INTO privacy_states
			(person_id, takedown_at, retention_policy, deletion_state, legal_hold_until)
		VALUES ($1, now(), $2, 'takedown_pending', $3)
		ON CONFLICT (person_id) DO UPDATE SET
			takedown_at = EXCLUDED.takedown_at, retention_policy = EXCLUDED.retention_policy,
			deletion_state = 'takedown_pending', legal_hold_until = EXCLUDED.legal_hold_until,
			updated_at = now()
		RETURNING takedown_at`, input.PersonID, policyJSON, input.LegalHoldUntil).Scan(&takedownAt); err != nil {
		return PrivacyTakedownResult{}, fmt.Errorf("record privacy takedown: %w", err)
	}
	return PrivacyTakedownResult{
		OperationID: operation.ID, PersonID: input.PersonID, TakedownAt: takedownAt.UTC(),
		DeletionState: "takedown_pending", LegalHoldUntil: input.LegalHoldUntil,
	}, nil
}
