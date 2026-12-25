// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/identity"
)

// IdentityClaimResult is the safe public result of a claim submission.
type IdentityClaimResult struct {
	OperationID       uuid.UUID `json:"operation_id"`
	ClaimID           uuid.UUID `json:"claim_id"`
	PersonID          uuid.UUID `json:"person_id"`
	Disposition       string    `json:"disposition"`
	AssertedAt        time.Time `json:"asserted_at"`
	NormalizerVersion int       `json:"normalizer_version,omitempty"`
}

// IdentityClaimSubmissionInput combines operation metadata with a claim. The
// operation request must contain the canonical claim request so idempotency is
// bound to the complete submission.
type IdentityClaimSubmissionInput struct {
	Operation IdentityOperationInput
	Claim     IdentityClaimInput
}

func identityClaimSubmissionRequest(claim IdentityClaimInput) (json.RawMessage, error) {
	var evidence any = map[string]any{}
	if len(claim.Evidence) > 0 {
		if err := json.Unmarshal(claim.Evidence, &evidence); err != nil {
			return nil, fmt.Errorf("decode identity claim evidence: %w", err)
		}
	}
	if evidence == nil {
		evidence = map[string]any{}
	}
	canonicalEvidence, err := json.Marshal(evidence)
	if err != nil {
		return nil, fmt.Errorf("encode identity claim evidence: %w", err)
	}
	request, err := json.Marshal(struct {
		Kind            string          `json:"kind"`
		Value           string          `json:"value"`
		ForgeInstanceID *uuid.UUID      `json:"forge_instance_id,omitempty"`
		Disposition     string          `json:"disposition"`
		Evidence        json.RawMessage `json:"evidence"`
	}{
		Kind: claim.IdentityKey.Kind, Value: claim.IdentityKey.Normalized,
		ForgeInstanceID: claim.IdentityKey.ForgeInstanceID, Disposition: claim.Disposition,
		Evidence: canonicalEvidence,
	})
	if err != nil {
		return nil, fmt.Errorf("encode identity claim request: %w", err)
	}
	return request, nil
}

// ExecuteIdentityClaimSubmission records a claim submission. Proposed, rejected
// and conflict dispositions do not change assignments. Accepted claims require
// manual review and queue a new normalization generation.
func (s *Store) ExecuteIdentityClaimSubmission(
	ctx context.Context, input IdentityClaimSubmissionInput,
) (IdentityClaimResult, bool, error) {
	claim, err := normalizeIdentityClaimInput(input.Claim)
	if err != nil {
		return IdentityClaimResult{}, false, err
	}
	if claim.Disposition == "accepted" && (claim.Method != "manual" || claim.ReviewedBy == "") {
		return IdentityClaimResult{}, false, errors.New("accepted identity claims require manual review")
	}
	request, err := identityClaimSubmissionRequest(claim)
	if err != nil {
		return IdentityClaimResult{}, false, err
	}
	input.Operation.Request = request
	if input.Operation.Kind != "" && input.Operation.Kind != IdentityOperationClaim {
		return IdentityClaimResult{}, false, errors.New("identity claim operation kind must be claim")
	}
	if input.Operation.TargetPersonID != uuid.Nil {
		return IdentityClaimResult{}, false, errors.New("identity claim operation cannot have a target person")
	}
	input.Operation.Kind = IdentityOperationClaim
	if input.Operation.PersonID == uuid.Nil {
		input.Operation.PersonID = claim.PersonID
	}
	if input.Operation.PersonID != claim.PersonID {
		return IdentityClaimResult{}, false, errors.New("identity claim operation person does not match the claim")
	}
	input.Claim = claim
	operationResult, err := s.ExecuteIdentityOperation(ctx, input.Operation,
		func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
			claim, err := claimIdentityTx(ctx, tx, input.Claim)
			if err != nil {
				return nil, err
			}
			if claim.Disposition == "accepted" {
				if err := queueIdentityOperationRenormalization(ctx, tx, operation,
					identity.Kind(input.Claim.IdentityKey.Kind), input.Claim.IdentityKey.Normalized, input.Claim.IdentityKey.ForgeInstanceID); err != nil {
					return nil, err
				}
			}
			result := IdentityClaimResult{
				OperationID: operation.ID, ClaimID: claim.ID, PersonID: claim.PersonID,
				Disposition: claim.Disposition, AssertedAt: claim.AssertedAt,
			}
			if claim.Disposition == "accepted" {
				result.NormalizerVersion = operation.NormalizerVersion
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				return nil, fmt.Errorf("encode identity claim result: %w", err)
			}
			return encoded, nil
		})
	if err != nil {
		return IdentityClaimResult{}, false, err
	}
	var result IdentityClaimResult
	if err := json.Unmarshal(operationResult.Operation.Result, &result); err != nil {
		return IdentityClaimResult{}, false, fmt.Errorf("decode identity claim result: %w", err)
	}
	return result, operationResult.Replayed, nil
}
