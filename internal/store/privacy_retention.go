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

// ErrInvalidRetention indicates a malformed policy or hold change.
var ErrInvalidRetention = errors.New("invalid retention change")

// RetentionChange requests exactly one change to a takedown schedule.
type RetentionChange struct {
	ExpectedVersion int64                   `json:"expected_version"`
	Reason          string                  `json:"reason"`
	Policy          *PrivacyRetentionPolicy `json:"policy,omitempty"`
	HoldUntil       *time.Time              `json:"hold_until,omitempty"`
	ReleaseHold     *bool                   `json:"release_hold,omitempty"`
}

// RetentionSchedule contains only fields safe for the operator response.
type RetentionSchedule struct {
	OperationID uuid.UUID              `json:"operation_id"`
	Version     int64                  `json:"version"`
	Policy      PrivacyRetentionPolicy `json:"policy"`
	TakedownAt  time.Time              `json:"takedown_at"`
	HoldUntil   *time.Time             `json:"hold_until,omitempty"`
	DerivedDue  time.Time              `json:"derived_due"`
	RawDue      time.Time              `json:"raw_due"`
	AuditDue    time.Time              `json:"audit_due"`
}

func (c RetentionChange) action() (string, error) {
	if c.ExpectedVersion < 1 || c.Reason == "" || len(c.Reason) > 500 || strings.ContainsRune(c.Reason, 0) {
		return "", ErrInvalidRetention
	}
	switch {
	case c.Policy != nil && c.HoldUntil == nil && c.ReleaseHold == nil:
		p := c.Policy
		if p.DerivedDays < 1 || p.DerivedDays > p.RawDays || p.RawDays > p.AuditDays ||
			p.AuditDays > 36500 || p.BackupDays < 1 || p.BackupDays > 36500 {
			return "", ErrInvalidRetention
		}
		return "replace_policy", nil
	case c.Policy == nil && c.HoldUntil != nil && c.ReleaseHold == nil:
		return "place_hold", nil
	case c.Policy == nil && c.HoldUntil == nil && c.ReleaseHold != nil && *c.ReleaseHold:
		return "release_hold", nil
	default:
		return "", ErrInvalidRetention
	}
}

// PrivacyRetention reads the latest committed version, including hidden people.
func (s *Store) PrivacyRetention(ctx context.Context, id uuid.UUID) (RetentionSchedule, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return readRetention(ctx, s.db, id)
}

func readRetention(ctx context.Context, q rowQuerier, id uuid.UUID) (RetentionSchedule, error) {
	var r RetentionSchedule
	err := q.QueryRow(ctx, `
		SELECT operation_id, policy_version, takedown_at, legal_hold_until,
		       derived_days, raw_days, audit_days, backup_days, derived_due, raw_due, audit_due
		FROM privacy_ledger WHERE person_id = $1 ORDER BY policy_version DESC LIMIT 1`, id).
		Scan(&r.OperationID, &r.Version, &r.TakedownAt, &r.HoldUntil,
			&r.Policy.DerivedDays, &r.Policy.RawDays, &r.Policy.AuditDays, &r.Policy.BackupDays,
			&r.DerivedDue, &r.RawDue, &r.AuditDue)
	if errors.Is(err, pgx.ErrNoRows) {
		return RetentionSchedule{}, ErrNotFound
	}
	if err != nil {
		return RetentionSchedule{}, fmt.Errorf("read retention schedule: %w", err)
	}
	r.TakedownAt = r.TakedownAt.UTC()
	r.DerivedDue, r.RawDue, r.AuditDue = r.DerivedDue.UTC(), r.RawDue.UTC(), r.AuditDue.UTC()
	if r.HoldUntil != nil {
		utc := r.HoldUntil.UTC()
		r.HoldUntil = &utc
	}
	return r, nil
}

// ChangePrivacyRetention checks time and version only after idempotency replay.
func (s *Store) ChangePrivacyRetention(ctx context.Context, op IdentityOperationInput, change RetentionChange) (RetentionSchedule, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	change.Reason = strings.TrimSpace(change.Reason)
	action, err := change.action()
	if err != nil || op.TargetPersonID != uuid.Nil || (op.Kind != "" && op.Kind != IdentityOperationRetention) {
		return RetentionSchedule{}, false, ErrInvalidRetention
	}
	if change.HoldUntil != nil {
		utc := change.HoldUntil.UTC()
		change.HoldUntil = &utc
	}
	op.Kind = IdentityOperationRetention
	op.Request, err = json.Marshal(change)
	if err != nil {
		return RetentionSchedule{}, false, ErrInvalidRetention
	}
	op.Evidence, err = json.Marshal(map[string]string{"action": action, "reason": change.Reason})
	if err != nil {
		return RetentionSchedule{}, false, fmt.Errorf("encode retention evidence: %w", err)
	}
	result, err := s.ExecuteIdentityOperation(ctx, op, func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
		current, err := readRetention(ctx, tx, operation.PersonID)
		if err != nil {
			return nil, err
		}
		if current.Version != change.ExpectedVersion {
			return nil, ErrIdentityConflict
		}
		switch {
		case change.Policy != nil:
			var started bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (
				SELECT 1 FROM privacy_derived_batches WHERE person_id = $1)`, op.PersonID).Scan(&started); err != nil {
				return nil, fmt.Errorf("check derived cleanup progress: %w", err)
			}
			if started {
				return nil, ErrIdentityConflict
			}
			current.Policy = *change.Policy
		case change.HoldUntil != nil:
			// Use the database clock after waiting for the identity lock.
			var future bool
			if err := tx.QueryRow(ctx, `SELECT $1::timestamptz > clock_timestamp()`, change.HoldUntil).Scan(&future); err != nil {
				return nil, fmt.Errorf("check hold deadline: %w", err)
			}
			if !future {
				return nil, ErrExpiredHold
			}
			current.HoldUntil = change.HoldUntil
		case change.ReleaseHold != nil:
			if current.HoldUntil == nil {
				return nil, ErrIdentityConflict
			}
			current.HoldUntil = nil
		}
		if err := appendRetention(ctx, tx, operation, current); err != nil {
			return nil, err
		}
		saved, err := readRetention(ctx, tx, operation.PersonID)
		if err != nil {
			return nil, err
		}
		return json.Marshal(saved)
	})
	if err != nil {
		return RetentionSchedule{}, false, err
	}
	var schedule RetentionSchedule
	if err := json.Unmarshal(result.Operation.Result, &schedule); err != nil {
		return RetentionSchedule{}, false, fmt.Errorf("decode retention result: %w", err)
	}
	return schedule, result.Replayed, nil
}

// The identity operation holds the global identity and person locks. Later
// versions inherit the immutable claim and event scope of version 1 by person ID.
func appendRetention(ctx context.Context, tx pgx.Tx, op *IdentityOperation, r RetentionSchedule) error {
	p := r.Policy
	tag, err := tx.Exec(ctx, `
		WITH changed AS (
		    UPDATE privacy_states SET retention_policy = $2, legal_hold_until = $3, updated_at = clock_timestamp()
		    WHERE person_id = $1 AND takedown_at IS NOT NULL AND deletion_state = 'takedown_pending'
		    RETURNING person_id, takedown_at, legal_hold_until, deletion_state
		), head AS (
		    UPDATE privacy_installation SET revision = revision + 1 WHERE EXISTS (SELECT 1 FROM changed)
		    RETURNING installation_id, revision
		)
		INSERT INTO privacy_ledger
		    (revision, installation_id, person_id, operation_id, policy_version,
		     takedown_at, legal_hold_until, deletion_state, derived_days, raw_days,
		     audit_days, backup_days, derived_due, raw_due, audit_due)
		SELECT revision, installation_id, person_id, $4, $5,
		       takedown_at, legal_hold_until, deletion_state, $6, $7, $8, $9,
		       takedown_at + $6::integer * interval '24 hours',
		       takedown_at + $7::integer * interval '24 hours',
		       takedown_at + $8::integer * interval '24 hours'
		FROM changed CROSS JOIN head`, op.PersonID, p, r.HoldUntil, op.ID, r.Version+1,
		p.DerivedDays, p.RawDays, p.AuditDays, p.BackupDays)
	if err != nil {
		return fmt.Errorf("append retention revision: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrIdentityConflict
	}
	return nil
}
