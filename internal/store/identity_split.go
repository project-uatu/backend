// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/identity"
)

// IdentitySplitInput describes an explicit split of selected identity keys from
// one person to another. Collection jobs and checkpoints are not merged.
type IdentitySplitInput struct {
	Operation      IdentityOperationInput
	PersonID       uuid.UUID
	TargetPersonID uuid.UUID
	DisplayName    *string
	Keys           []IdentityKey
}

type identitySplitCanonicalKey struct {
	Kind            string     `json:"kind"`
	Value           string     `json:"value"`
	ForgeInstanceID *uuid.UUID `json:"forge_instance_id,omitempty"`
}

type identitySplitCanonicalRequest struct {
	SourcePersonID uuid.UUID                   `json:"source_person_id"`
	TargetPersonID *uuid.UUID                  `json:"target_person_id,omitempty"`
	DisplayName    *string                     `json:"display_name,omitempty"`
	Keys           []identitySplitCanonicalKey `json:"keys"`
}

// IdentitySplitResult is the safe public result of a split.
type IdentitySplitResult struct {
	OperationID       uuid.UUID   `json:"operation_id"`
	SourcePersonID    uuid.UUID   `json:"source_person_id"`
	TargetPersonID    uuid.UUID   `json:"target_person_id"`
	ClaimIDs          []uuid.UUID `json:"claim_ids"`
	NormalizerVersion int         `json:"normalizer_version"`
}

func normalizeIdentitySplitKeys(ctx context.Context, q rowQuerier, keys []IdentityKey) ([]IdentityKey, error) {
	if len(keys) == 0 || len(keys) > 100 {
		return nil, errors.New("identity split requires 1 to 100 identity keys")
	}
	normalized := make([]IdentityKey, len(keys))
	seen := make(map[string]bool, len(keys))
	for i, key := range keys {
		if key.Kind == "" || key.Value == "" {
			return nil, errors.New("identity split keys require kind and value")
		}
		var err error
		if key.Kind == string(identity.KindEmail) {
			if key.ForgeInstanceID != nil {
				return nil, errors.New("email identity keys must be global")
			}
			key.Normalized, err = identity.Normalize("github", identity.KindEmail, key.Value)
		} else {
			if key.ForgeInstanceID == nil {
				return nil, errors.New("forge identity keys require an instance")
			}
			var profile SourceProfile
			profile, err = profileForForge(ctx, q, *key.ForgeInstanceID)
			if err == nil {
				key.Normalized, err = identity.Normalize(profile.Provider, identity.Kind(key.Kind), key.Value)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("normalize identity split key: %w", err)
		}
		forgeKey := ""
		if key.ForgeInstanceID != nil {
			forgeKey = key.ForgeInstanceID.String()
		}
		fingerprint := key.Kind + "\x00" + key.Normalized + "\x00" + forgeKey
		if seen[fingerprint] {
			return nil, errors.New("identity split keys must be unique")
		}
		seen[fingerprint] = true
		normalized[i] = key
	}
	sort.Slice(normalized, func(i, j int) bool {
		left, right := "", ""
		if normalized[i].ForgeInstanceID != nil {
			left = normalized[i].ForgeInstanceID.String()
		}
		if normalized[j].ForgeInstanceID != nil {
			right = normalized[j].ForgeInstanceID.String()
		}
		if left != right {
			return left < right
		}
		if normalized[i].Kind != normalized[j].Kind {
			return normalized[i].Kind < normalized[j].Kind
		}
		return normalized[i].Normalized < normalized[j].Normalized
	})
	return normalized, nil
}

// ExecuteIdentitySplit moves selected identity assignments to a new or existing
// person and queues re-normalization for every moved key. It does not merge
// person-scoped jobs, checkpoints or coverage.
func (s *Store) ExecuteIdentitySplit(ctx context.Context, input IdentitySplitInput) (IdentitySplitResult, bool, error) {
	if input.PersonID == uuid.Nil {
		return IdentitySplitResult{}, false, errors.New("identity split requires a source person")
	}
	if input.TargetPersonID == input.PersonID && input.TargetPersonID != uuid.Nil {
		return IdentitySplitResult{}, false, errors.New("identity split target must differ from its source")
	}
	if input.DisplayName != nil && len(*input.DisplayName) > 200 {
		return IdentitySplitResult{}, false, errors.New("identity split display name is too long")
	}
	keys, err := normalizeIdentitySplitKeys(ctx, s.db, input.Keys)
	if err != nil {
		return IdentitySplitResult{}, false, err
	}
	input.Keys = keys
	if input.Operation.Kind != "" && input.Operation.Kind != IdentityOperationSplit {
		return IdentitySplitResult{}, false, errors.New("identity split operation kind must be split")
	}
	if input.Operation.TargetPersonID != input.TargetPersonID {
		return IdentitySplitResult{}, false, errors.New("identity split operation target does not match the request")
	}
	input.Operation.Kind = IdentityOperationSplit
	if input.Operation.PersonID == uuid.Nil {
		input.Operation.PersonID = input.PersonID
	}
	if input.Operation.PersonID != input.PersonID {
		return IdentitySplitResult{}, false, errors.New("identity split operation person does not match the source")
	}
	canonicalKeys := make([]identitySplitCanonicalKey, len(input.Keys))
	for i, key := range input.Keys {
		canonicalKeys[i] = identitySplitCanonicalKey{
			Kind: key.Kind, Value: key.Normalized, ForgeInstanceID: key.ForgeInstanceID,
		}
	}
	var targetPersonID *uuid.UUID
	if input.TargetPersonID != uuid.Nil {
		targetPersonID = &input.TargetPersonID
	}
	canonicalRequest, err := json.Marshal(identitySplitCanonicalRequest{
		SourcePersonID: input.PersonID, TargetPersonID: targetPersonID,
		DisplayName: input.DisplayName, Keys: canonicalKeys,
	})
	if err != nil {
		return IdentitySplitResult{}, false, fmt.Errorf("encode identity split request: %w", err)
	}
	input.Operation.Request = canonicalRequest
	operationResult, err := s.ExecuteIdentityOperation(ctx, input.Operation,
		func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
			result, err := splitIdentityTx(ctx, tx, input, operation)
			if err != nil {
				return nil, err
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				return nil, fmt.Errorf("encode identity split result: %w", err)
			}
			return encoded, nil
		})
	if err != nil {
		return IdentitySplitResult{}, false, err
	}
	var result IdentitySplitResult
	if err := json.Unmarshal(operationResult.Operation.Result, &result); err != nil {
		return IdentitySplitResult{}, false, fmt.Errorf("decode identity split result: %w", err)
	}
	return result, operationResult.Replayed, nil
}

func splitIdentityTx(ctx context.Context, tx pgx.Tx, input IdentitySplitInput, operation *IdentityOperation) (IdentitySplitResult, error) {
	targetID := input.TargetPersonID
	if targetID == uuid.Nil {
		targetID = uuid.New()
		if _, err := tx.Exec(ctx, `INSERT INTO persons (id, display_name) VALUES ($1, $2)`, targetID, input.DisplayName); err != nil {
			return IdentitySplitResult{}, fmt.Errorf("create split target person: %w", err)
		}
		operation.TargetPersonID = targetID
	}
	result := IdentitySplitResult{
		OperationID: operation.ID, SourcePersonID: input.PersonID, TargetPersonID: targetID,
		ClaimIDs: make([]uuid.UUID, 0, len(input.Keys)), NormalizerVersion: operation.NormalizerVersion,
	}
	for _, key := range input.Keys {
		var keyID uuid.UUID
		var err error
		if key.ForgeInstanceID == nil {
			err = tx.QueryRow(ctx, `
				SELECT id FROM identity_keys
				WHERE forge_instance_id IS NULL AND kind = $1 AND normalized_value = $2 FOR UPDATE`,
				key.Kind, key.Normalized).Scan(&keyID)
		} else {
			err = tx.QueryRow(ctx, `
				SELECT id FROM identity_keys
				WHERE forge_instance_id = $1 AND kind = $2 AND normalized_value = $3 FOR UPDATE`,
				*key.ForgeInstanceID, key.Kind, key.Normalized).Scan(&keyID)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return IdentitySplitResult{}, fmt.Errorf("identity key: %w", ErrNotFound)
		}
		if err != nil {
			return IdentitySplitResult{}, fmt.Errorf("load identity split key: %w", err)
		}
		var assignedPerson, oldClaimID uuid.UUID
		err = tx.QueryRow(ctx, `
			SELECT person_id, claim_id FROM identity_assignments
			WHERE identity_key_id = $1 FOR UPDATE`, keyID).Scan(&assignedPerson, &oldClaimID)
		if errors.Is(err, pgx.ErrNoRows) {
			return IdentitySplitResult{}, fmt.Errorf("%w: identity key is not assigned", ErrIdentityConflict)
		}
		if err != nil {
			return IdentitySplitResult{}, fmt.Errorf("load identity split assignment: %w", err)
		}
		if assignedPerson != input.PersonID {
			return IdentitySplitResult{}, fmt.Errorf("%w: identity key belongs to another person", ErrIdentityConflict)
		}
		newClaimID := uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO identity_claims
				(id, identity_key_id, person_id, method, asserted_by, evidence, disposition)
			VALUES ($1, $2, $3, 'api_split', 'api', $4, 'accepted')`,
			newClaimID, keyID, targetID, json.RawMessage(`{"source":"authenticated_api"}`)); err != nil {
			return IdentitySplitResult{}, fmt.Errorf("record identity split claim: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			UPDATE identity_assignments SET person_id = $2, claim_id = $3, assigned_at = now()
			WHERE identity_key_id = $1`, keyID, targetID, newClaimID)
		if err != nil {
			return IdentitySplitResult{}, fmt.Errorf("move identity split assignment: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return IdentitySplitResult{}, ErrLeaseLost
		}
		if _, err := tx.Exec(ctx, `UPDATE identity_claims SET disposition = 'superseded' WHERE id = $1`, oldClaimID); err != nil {
			return IdentitySplitResult{}, fmt.Errorf("supersede identity split claim: %w", err)
		}
		if err := queueIdentityOperationRenormalization(ctx, tx, operation,
			identity.Kind(key.Kind), key.Normalized, key.ForgeInstanceID); err != nil {
			return IdentitySplitResult{}, err
		}
		result.ClaimIDs = append(result.ClaimIDs, newClaimID)
	}
	return result, nil
}
