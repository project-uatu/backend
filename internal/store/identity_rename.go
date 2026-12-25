// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/identity"
)

// IdentityRenameInput describes an explicit login rename for an existing source
// account. The operation request is derived from the normalized rename so a
// caller cannot bind idempotency to unrelated metadata.
type IdentityRenameInput struct {
	Operation       IdentityOperationInput
	PersonID        uuid.UUID
	ForgeInstanceID uuid.UUID
	AccountID       string
	NewLogin        string
}

// IdentityRenameResult is the safe public result of a rename. It contains claim
// and generation identifiers, never the account ID or login values.
type IdentityRenameResult struct {
	OperationID       uuid.UUID  `json:"operation_id"`
	PersonID          uuid.UUID  `json:"person_id"`
	OldClaimID        *uuid.UUID `json:"old_claim_id,omitempty"`
	AliasClaimID      *uuid.UUID `json:"alias_claim_id,omitempty"`
	NewClaimID        uuid.UUID  `json:"new_claim_id"`
	NormalizerVersion int        `json:"normalizer_version"`
}

// ExecuteIdentityRename performs an audited login rename for an existing source
// account and queues re-normalization for both the old and new login keys.
func (s *Store) ExecuteIdentityRename(ctx context.Context, input IdentityRenameInput) (IdentityRenameResult, bool, error) {
	if input.PersonID == uuid.Nil || input.ForgeInstanceID == uuid.Nil || input.AccountID == "" || input.NewLogin == "" {
		return IdentityRenameResult{}, false, errors.New("rename requires person, forge, account ID and new login")
	}
	profile, err := profileForForge(ctx, s.db, input.ForgeInstanceID)
	if err != nil {
		return IdentityRenameResult{}, false, err
	}
	input.AccountID, err = identity.Normalize(profile.Provider, identity.KindAccountID, input.AccountID)
	if err != nil {
		return IdentityRenameResult{}, false, fmt.Errorf("normalize account ID: %w", err)
	}
	if profile.Provider == "github" {
		accountID, err := strconv.ParseInt(input.AccountID, 10, 64)
		if err != nil || accountID <= 0 {
			return IdentityRenameResult{}, false, errors.New("GitHub account ID must be a positive integer")
		}
	}
	normalizedLogin, err := identity.Normalize(profile.Provider, identity.KindLogin, input.NewLogin)
	if err != nil {
		return IdentityRenameResult{}, false, fmt.Errorf("normalize new login: %w", err)
	}
	if input.Operation.Kind != "" && input.Operation.Kind != IdentityOperationRename {
		return IdentityRenameResult{}, false, errors.New("identity rename operation kind must be rename")
	}
	if input.Operation.TargetPersonID != uuid.Nil {
		return IdentityRenameResult{}, false, errors.New("identity rename operation cannot have a target person")
	}
	input.Operation.Kind = IdentityOperationRename
	if input.Operation.PersonID == uuid.Nil {
		input.Operation.PersonID = input.PersonID
	}
	if input.Operation.PersonID != input.PersonID {
		return IdentityRenameResult{}, false, errors.New("identity rename operation person does not match the account")
	}
	canonicalRequest, err := json.Marshal(struct {
		ForgeInstanceID uuid.UUID `json:"forge_instance_id"`
		AccountID       string    `json:"account_id"`
		Login           string    `json:"login"`
	}{ForgeInstanceID: input.ForgeInstanceID, AccountID: input.AccountID, Login: normalizedLogin})
	if err != nil {
		return IdentityRenameResult{}, false, fmt.Errorf("encode identity rename request: %w", err)
	}
	input.Operation.Request = canonicalRequest
	operationResult, err := s.ExecuteIdentityOperation(ctx, input.Operation,
		func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
			result, err := renameAccountTx(ctx, tx, input, profile, operation)
			if err != nil {
				return nil, err
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				return nil, fmt.Errorf("encode identity rename result: %w", err)
			}
			return encoded, nil
		})
	if err != nil {
		return IdentityRenameResult{}, false, err
	}
	var result IdentityRenameResult
	if err := json.Unmarshal(operationResult.Operation.Result, &result); err != nil {
		return IdentityRenameResult{}, false, fmt.Errorf("decode identity rename result: %w", err)
	}
	return result, operationResult.Replayed, nil
}

func renameAccountTx(
	ctx context.Context, tx pgx.Tx, input IdentityRenameInput, profile SourceProfile, operation *IdentityOperation,
) (IdentityRenameResult, error) {
	var accountPersonID uuid.UUID
	var oldLogin string
	err := tx.QueryRow(ctx, `
		SELECT person_id, login FROM source_accounts
		WHERE forge_instance_id = $1 AND account_id = $2 FOR UPDATE`,
		input.ForgeInstanceID, input.AccountID).Scan(&accountPersonID, &oldLogin)
	if errors.Is(err, pgx.ErrNoRows) {
		return IdentityRenameResult{}, fmt.Errorf("source account %s: %w", input.AccountID, ErrNotFound)
	}
	if err != nil {
		return IdentityRenameResult{}, fmt.Errorf("load source account: %w", err)
	}
	if accountPersonID != input.PersonID {
		return IdentityRenameResult{}, fmt.Errorf("%w: account belongs to another person", ErrIdentityConflict)
	}
	normalizedOld, err := identity.Normalize(profile.Provider, identity.KindLogin, oldLogin)
	if err != nil {
		return IdentityRenameResult{}, fmt.Errorf("normalize current login: %w", err)
	}
	normalizedNew, err := identity.Normalize(profile.Provider, identity.KindLogin, input.NewLogin)
	if err != nil {
		return IdentityRenameResult{}, fmt.Errorf("normalize new login: %w", err)
	}
	if normalizedOld == normalizedNew {
		return IdentityRenameResult{}, fmt.Errorf("%w: login is unchanged", ErrIdentityConflict)
	}

	var oldKeyID uuid.UUID
	err = tx.QueryRow(ctx, `
		SELECT id FROM identity_keys
		WHERE forge_instance_id = $1 AND kind = 'login' AND normalized_value = $2 FOR UPDATE`,
		input.ForgeInstanceID, normalizedOld).Scan(&oldKeyID)
	if errors.Is(err, pgx.ErrNoRows) {
		oldKeyID = uuid.Nil
	} else if err != nil {
		return IdentityRenameResult{}, fmt.Errorf("load current login key: %w", err)
	}
	var oldClaimID uuid.UUID
	if oldKeyID != uuid.Nil {
		var assignedPerson uuid.UUID
		err = tx.QueryRow(ctx, `
			SELECT claim_id, person_id FROM identity_assignments WHERE identity_key_id = $1 FOR UPDATE`, oldKeyID).
			Scan(&oldClaimID, &assignedPerson)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return IdentityRenameResult{}, fmt.Errorf("load current login assignment: %w", err)
		}
		if err == nil && assignedPerson != input.PersonID {
			return IdentityRenameResult{}, fmt.Errorf("%w: current login belongs to another person", ErrIdentityConflict)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			oldClaimID = uuid.Nil
		}
	}

	newKeyID := uuid.New()
	if _, err := tx.Exec(ctx, `
		INSERT INTO identity_keys (id, forge_instance_id, kind, value, normalized_value)
		VALUES ($1, $2, 'login', $3, $4) ON CONFLICT DO NOTHING`,
		newKeyID, input.ForgeInstanceID, input.NewLogin, normalizedNew); err != nil {
		return IdentityRenameResult{}, fmt.Errorf("insert new login key: %w", err)
	}
	if err := tx.QueryRow(ctx, `
		SELECT id FROM identity_keys
		WHERE forge_instance_id = $1 AND kind = 'login' AND normalized_value = $2 FOR UPDATE`,
		input.ForgeInstanceID, normalizedNew).Scan(&newKeyID); err != nil {
		return IdentityRenameResult{}, fmt.Errorf("load new login key: %w", err)
	}
	var newAssignedPerson uuid.UUID
	err = tx.QueryRow(ctx, `SELECT person_id FROM identity_assignments WHERE identity_key_id = $1`, newKeyID).
		Scan(&newAssignedPerson)
	if err == nil && newAssignedPerson != input.PersonID {
		return IdentityRenameResult{}, fmt.Errorf("%w: new login belongs to another person", ErrIdentityConflict)
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return IdentityRenameResult{}, fmt.Errorf("check new login assignment: %w", err)
	}

	aliasClaimID := uuid.Nil
	if oldClaimID != uuid.Nil {
		aliasClaimID = uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO identity_claims
				(id, identity_key_id, person_id, method, asserted_by, evidence, disposition)
			VALUES ($1, $2, $3, 'api_rename', 'api', $4, 'accepted')`,
			aliasClaimID, oldKeyID, input.PersonID, json.RawMessage(`{"source":"authenticated_api","reason":"rename_alias"}`)); err != nil {
			return IdentityRenameResult{}, fmt.Errorf("record old login alias claim: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE identity_assignments SET claim_id = $2, assigned_at = now() WHERE identity_key_id = $1`,
			oldKeyID, aliasClaimID); err != nil {
			return IdentityRenameResult{}, fmt.Errorf("preserve old login assignment: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE identity_claims SET disposition = 'superseded' WHERE id = $1`, oldClaimID); err != nil {
			return IdentityRenameResult{}, fmt.Errorf("supersede old login claim: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE source_accounts SET login = $3, updated_at = now()
		WHERE forge_instance_id = $1 AND account_id = $2 AND person_id = $4`,
		input.ForgeInstanceID, input.AccountID, input.NewLogin, input.PersonID); err != nil {
		return IdentityRenameResult{}, fmt.Errorf("update source account login: %w", err)
	}
	newClaim, err := claimIdentityTx(ctx, tx, IdentityClaimInput{
		IdentityKey: IdentityKey{
			Kind: "login", Value: input.NewLogin, Normalized: normalizedNew, ForgeInstanceID: &input.ForgeInstanceID,
		},
		PersonID: input.PersonID, Method: "api_rename", AssertedBy: "api",
		Disposition: "accepted", Evidence: json.RawMessage(`{"source":"authenticated_api"}`),
	})
	if err != nil {
		return IdentityRenameResult{}, err
	}
	if err := queueIdentityOperationRenormalization(ctx, tx, operation, identity.KindLogin, normalizedOld, &input.ForgeInstanceID); err != nil {
		return IdentityRenameResult{}, err
	}
	if err := queueIdentityOperationRenormalization(ctx, tx, operation, identity.KindLogin, normalizedNew, &input.ForgeInstanceID); err != nil {
		return IdentityRenameResult{}, err
	}
	result := IdentityRenameResult{
		OperationID: operation.ID, PersonID: input.PersonID, NewClaimID: newClaim.ID,
		NormalizerVersion: operation.NormalizerVersion,
	}
	if oldClaimID != uuid.Nil {
		result.OldClaimID = &oldClaimID
	}
	if aliasClaimID != uuid.Nil {
		result.AliasClaimID = &aliasClaimID
	}
	return result, nil
}
