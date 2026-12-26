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

// IdentityMergeInput describes an audited merge of one person into another.
type IdentityMergeInput struct {
	Operation      IdentityOperationInput
	PersonID       uuid.UUID
	TargetPersonID uuid.UUID
}

// IdentityMergeResult is the safe public result of a merge.
type IdentityMergeResult struct {
	OperationID       uuid.UUID   `json:"operation_id"`
	SourcePersonID    uuid.UUID   `json:"source_person_id"`
	TargetPersonID    uuid.UUID   `json:"target_person_id"`
	ClaimIDs          []uuid.UUID `json:"claim_ids"`
	NormalizerVersion int         `json:"normalizer_version"`
	CollectionJobIDs  []uuid.UUID `json:"collection_job_ids"`
}

// ExecuteIdentityMerge merges one person into another with audited assignments
// and a fresh collection plan. Ambiguous account or aggregate state returns a
// conflict instead of being guessed.
func (s *Store) ExecuteIdentityMerge(ctx context.Context, input IdentityMergeInput) (IdentityMergeResult, bool, error) {
	if input.PersonID == uuid.Nil || input.TargetPersonID == uuid.Nil || input.PersonID == input.TargetPersonID {
		return IdentityMergeResult{}, false, errors.New("identity merge requires distinct source and target people")
	}
	if input.Operation.Kind != "" && input.Operation.Kind != IdentityOperationMerge {
		return IdentityMergeResult{}, false, errors.New("identity merge operation kind must be merge")
	}
	if input.Operation.TargetPersonID == uuid.Nil {
		input.Operation.TargetPersonID = input.TargetPersonID
	}
	if input.Operation.TargetPersonID != input.TargetPersonID {
		return IdentityMergeResult{}, false, errors.New("identity merge operation target does not match the request")
	}
	input.Operation.Kind = IdentityOperationMerge
	if input.Operation.PersonID == uuid.Nil {
		input.Operation.PersonID = input.PersonID
	}
	if input.Operation.PersonID != input.PersonID {
		return IdentityMergeResult{}, false, errors.New("identity merge operation person does not match the source")
	}
	canonicalRequest, err := json.Marshal(struct {
		SourcePersonID uuid.UUID `json:"source_person_id"`
		TargetPersonID uuid.UUID `json:"target_person_id"`
	}{SourcePersonID: input.PersonID, TargetPersonID: input.TargetPersonID})
	if err != nil {
		return IdentityMergeResult{}, false, fmt.Errorf("encode identity merge request: %w", err)
	}
	input.Operation.Request = canonicalRequest
	operationResult, err := s.ExecuteIdentityOperation(ctx, input.Operation,
		func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
			result, err := mergePeopleTx(ctx, tx, input, operation)
			if err != nil {
				return nil, err
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				return nil, fmt.Errorf("encode identity merge result: %w", err)
			}
			return encoded, nil
		})
	if err != nil {
		return IdentityMergeResult{}, false, err
	}
	var result IdentityMergeResult
	if err := json.Unmarshal(operationResult.Operation.Result, &result); err != nil {
		return IdentityMergeResult{}, false, fmt.Errorf("decode identity merge result: %w", err)
	}
	return result, operationResult.Replayed, nil
}

type mergeSourceAccount struct {
	forgeInstanceID uuid.UUID
	accountID       string
}

type mergeIdentity struct {
	keyID           uuid.UUID
	kind            string
	normalized      string
	forgeInstanceID *uuid.UUID
	oldClaimID      uuid.UUID
}

func mergePeopleTx(ctx context.Context, tx pgx.Tx, input IdentityMergeInput, operation *IdentityOperation) (IdentityMergeResult, error) {
	var sourceMergedInto, targetMergedInto *uuid.UUID
	if err := tx.QueryRow(ctx, `SELECT merged_into FROM persons WHERE id = $1`, input.PersonID).Scan(&sourceMergedInto); err != nil {
		return IdentityMergeResult{}, fmt.Errorf("load merge source: %w", err)
	}
	if err := tx.QueryRow(ctx, `SELECT merged_into FROM persons WHERE id = $1`, input.TargetPersonID).Scan(&targetMergedInto); err != nil {
		return IdentityMergeResult{}, fmt.Errorf("load merge target: %w", err)
	}
	if sourceMergedInto != nil || targetMergedInto != nil {
		return IdentityMergeResult{}, fmt.Errorf("%w: person is already merged", ErrIdentityConflict)
	}
	if err := mergeCancelCollection(ctx, tx, input.PersonID, input.TargetPersonID); err != nil {
		return IdentityMergeResult{}, err
	}
	if err := mergeMoveSourceAccounts(ctx, tx, input.PersonID, input.TargetPersonID); err != nil {
		return IdentityMergeResult{}, err
	}
	claimIDs, err := mergeMoveIdentities(ctx, tx, input.PersonID, input.TargetPersonID, operation)
	if err != nil {
		return IdentityMergeResult{}, err
	}
	if err := mergeMoveRepositories(ctx, tx, input.PersonID, input.TargetPersonID); err != nil {
		return IdentityMergeResult{}, err
	}
	if err := mergeMoveCounts(ctx, tx, input.PersonID, input.TargetPersonID); err != nil {
		return IdentityMergeResult{}, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE persons SET merged_into = $2, updated_at = now()
		WHERE id = $1 AND merged_into IS NULL`, input.PersonID, input.TargetPersonID); err != nil {
		return IdentityMergeResult{}, fmt.Errorf("soft-retire merge source: %w", err)
	}
	jobIDs, err := mergeQueueCollection(ctx, tx, input.TargetPersonID)
	if err != nil {
		return IdentityMergeResult{}, err
	}
	return IdentityMergeResult{
		OperationID: operation.ID, SourcePersonID: input.PersonID, TargetPersonID: input.TargetPersonID,
		ClaimIDs: claimIDs, NormalizerVersion: operation.NormalizerVersion, CollectionJobIDs: jobIDs,
	}, nil
}

func mergeCancelCollection(ctx context.Context, tx pgx.Tx, personIDs ...uuid.UUID) error {
	if _, err := tx.Exec(ctx, `
		UPDATE sync_runs SET status = 'canceled', finished_at = now()
		WHERE id IN (
			SELECT sync_run_id FROM jobs
			WHERE person_id = ANY($1) AND status IN ('queued', 'running') AND sync_run_id IS NOT NULL)`,
		personIDs); err != nil {
		return fmt.Errorf("cancel collection runs for merge: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET status = 'canceled', lease_owner = '', lease_expires_at = NULL,
		       fencing_token = NULL, last_error = 'identity merge', updated_at = now()
		WHERE person_id = ANY($1) AND status IN ('queued', 'running')`, personIDs); err != nil {
		return fmt.Errorf("cancel collection jobs for merge: %w", err)
	}
	return nil
}

func mergeMoveSourceAccounts(ctx context.Context, tx pgx.Tx, sourceID, targetID uuid.UUID) error {
	rows, err := tx.Query(ctx, `
		SELECT forge_instance_id, account_id FROM source_accounts
		WHERE person_id = $1 ORDER BY forge_instance_id, account_id`, sourceID)
	if err != nil {
		return fmt.Errorf("load merge source accounts: %w", err)
	}
	accounts := make([]mergeSourceAccount, 0)
	for rows.Next() {
		var account mergeSourceAccount
		if err := rows.Scan(&account.forgeInstanceID, &account.accountID); err != nil {
			rows.Close()
			return fmt.Errorf("scan merge source account: %w", err)
		}
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate merge source accounts: %w", err)
	}
	rows.Close()
	for _, account := range accounts {
		var existing string
		err := tx.QueryRow(ctx, `
			SELECT account_id FROM source_accounts
			WHERE forge_instance_id = $1 AND person_id = $2`, account.forgeInstanceID, targetID).Scan(&existing)
		if err == nil {
			return fmt.Errorf("%w: target already has an account for this forge", ErrIdentityConflict)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("check merge target account: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE source_accounts SET person_id = $2
			WHERE forge_instance_id = $1 AND account_id = $3 AND person_id = $4`,
			account.forgeInstanceID, targetID, account.accountID, sourceID); err != nil {
			return fmt.Errorf("move merge source account: %w", err)
		}
	}
	return nil
}

func mergeMoveIdentities(ctx context.Context, tx pgx.Tx, sourceID, targetID uuid.UUID, operation *IdentityOperation) ([]uuid.UUID, error) {
	rows, err := tx.Query(ctx, `
		SELECT ia.identity_key_id, ik.kind, ik.normalized_value,
		       COALESCE(ik.forge_instance_id, '00000000-0000-0000-0000-000000000000'), ia.claim_id
		FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ia.person_id = $1
		ORDER BY ik.forge_instance_id, ik.kind, ik.normalized_value
		FOR UPDATE OF ia`, sourceID)
	if err != nil {
		return nil, fmt.Errorf("load merge identities: %w", err)
	}
	identities := make([]mergeIdentity, 0)
	for rows.Next() {
		var item mergeIdentity
		var forge uuid.UUID
		if err := rows.Scan(&item.keyID, &item.kind, &item.normalized, &forge, &item.oldClaimID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan merge identity: %w", err)
		}
		if forge != uuid.Nil {
			item.forgeInstanceID = &forge
		}
		identities = append(identities, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate merge identities: %w", err)
	}
	rows.Close()
	claimIDs := make([]uuid.UUID, 0, len(identities))
	for _, item := range identities {
		var targetClaimID, targetPersonID uuid.UUID
		err := tx.QueryRow(ctx, `
			SELECT claim_id, person_id FROM identity_assignments
			WHERE identity_key_id = $1 FOR UPDATE`, item.keyID).Scan(&targetClaimID, &targetPersonID)
		targetExists := err == nil && targetPersonID == targetID
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("load merge target assignment: %w", err)
		}
		if err == nil && targetPersonID != sourceID && targetPersonID != targetID {
			return nil, fmt.Errorf("%w: identity key belongs to another person", ErrIdentityConflict)
		}
		newClaimID := uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO identity_claims
				(id, identity_key_id, person_id, method, asserted_by, evidence, disposition)
			VALUES ($1, $2, $3, 'api_merge', 'api', $4, 'accepted')`,
			newClaimID, item.keyID, targetID, json.RawMessage(`{"source":"authenticated_api"}`)); err != nil {
			return nil, fmt.Errorf("record merge claim: %w", err)
		}
		if targetExists {
			if _, err := tx.Exec(ctx, `
				UPDATE identity_assignments SET claim_id = $2, assigned_at = now()
				WHERE identity_key_id = $1`, item.keyID, newClaimID); err != nil {
				return nil, fmt.Errorf("update merge target assignment: %w", err)
			}
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE identity_assignments SET person_id = $2, claim_id = $3, assigned_at = now()
				WHERE identity_key_id = $1`, item.keyID, targetID, newClaimID); err != nil {
				return nil, fmt.Errorf("move merge assignment: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE identity_claims SET disposition = 'superseded' WHERE id = $1`, item.oldClaimID); err != nil {
			return nil, fmt.Errorf("supersede merge source claim: %w", err)
		}
		if targetExists && targetClaimID != item.oldClaimID {
			if _, err := tx.Exec(ctx, `UPDATE identity_claims SET disposition = 'superseded' WHERE id = $1`, targetClaimID); err != nil {
				return nil, fmt.Errorf("supersede merge target claim: %w", err)
			}
		}
		if err := queueIdentityOperationRenormalization(ctx, tx, operation,
			identity.Kind(item.kind), item.normalized, item.forgeInstanceID); err != nil {
			return nil, err
		}
		claimIDs = append(claimIDs, newClaimID)
	}
	return claimIDs, nil
}

func mergeMoveRepositories(ctx context.Context, tx pgx.Tx, sourceID, targetID uuid.UUID) error {
	rows, err := tx.Query(ctx, `
		SELECT forge_instance_id, repository, commit_scanned_through FROM known_repositories
		WHERE person_id = $1 ORDER BY forge_instance_id, repository`, sourceID)
	if err != nil {
		return fmt.Errorf("load merge repositories: %w", err)
	}
	type repository struct {
		forge   uuid.UUID
		name    string
		through *time.Time
	}
	repositories := make([]repository, 0)
	for rows.Next() {
		var item repository
		if err := rows.Scan(&item.forge, &item.name, &item.through); err != nil {
			rows.Close()
			return fmt.Errorf("scan merge repository: %w", err)
		}
		repositories = append(repositories, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate merge repositories: %w", err)
	}
	rows.Close()
	for _, item := range repositories {
		var targetThrough *time.Time
		err := tx.QueryRow(ctx, `
			SELECT commit_scanned_through FROM known_repositories
			WHERE person_id = $1 AND forge_instance_id = $2 AND repository = $3`,
			targetID, item.forge, item.name).Scan(&targetThrough)
		if err == nil {
			if _, err := tx.Exec(ctx, `
				UPDATE known_repositories SET commit_scanned_through =
					CASE WHEN commit_scanned_through IS NULL THEN $3
					     WHEN $3 IS NULL THEN commit_scanned_through
					     ELSE GREATEST(commit_scanned_through, $3) END
				WHERE person_id = $1 AND forge_instance_id = $2 AND repository = $4`,
				targetID, item.forge, item.through, item.name); err != nil {
				return fmt.Errorf("merge repository progress: %w", err)
			}
			if _, err := tx.Exec(ctx, `
				DELETE FROM known_repositories
				WHERE person_id = $1 AND forge_instance_id = $2 AND repository = $3`,
				sourceID, item.forge, item.name); err != nil {
				return fmt.Errorf("deduplicate merge repository: %w", err)
			}
		} else if errors.Is(err, pgx.ErrNoRows) {
			if _, err := tx.Exec(ctx, `
				UPDATE known_repositories SET person_id = $2
				WHERE person_id = $1 AND forge_instance_id = $3 AND repository = $4`,
				sourceID, targetID, item.forge, item.name); err != nil {
				return fmt.Errorf("move merge repository: %w", err)
			}
		} else {
			return fmt.Errorf("load merge target repository: %w", err)
		}
	}
	return nil
}

func mergeMoveCounts(ctx context.Context, tx pgx.Tx, sourceID, targetID uuid.UUID) error {
	rows, err := tx.Query(ctx, `
		SELECT id, forge_instance_id, activity_date, metric, kind FROM contribution_counts
		WHERE person_id = $1 ORDER BY forge_instance_id, activity_date, metric, kind`, sourceID)
	if err != nil {
		return fmt.Errorf("load merge contribution counts: %w", err)
	}
	type count struct {
		id     uuid.UUID
		forge  uuid.UUID
		date   time.Time
		metric string
		kind   string
	}
	counts := make([]count, 0)
	for rows.Next() {
		var item count
		if err := rows.Scan(&item.id, &item.forge, &item.date, &item.metric, &item.kind); err != nil {
			rows.Close()
			return fmt.Errorf("scan merge contribution count: %w", err)
		}
		counts = append(counts, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate merge contribution counts: %w", err)
	}
	rows.Close()
	for _, item := range counts {
		var existing uuid.UUID
		err := tx.QueryRow(ctx, `
			SELECT id FROM contribution_counts
			WHERE person_id = $1 AND forge_instance_id = $2 AND activity_date = $3 AND metric = $4 AND kind = $5`,
			targetID, item.forge, item.date, item.metric, item.kind).Scan(&existing)
		if err == nil {
			return fmt.Errorf("%w: duplicate contribution aggregate", ErrIdentityConflict)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("check merge contribution aggregate: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE contribution_counts SET person_id = $2 WHERE id = $1`, item.id, targetID); err != nil {
			return fmt.Errorf("move merge contribution count: %w", err)
		}
	}
	return nil
}

func mergeQueueCollection(ctx context.Context, tx pgx.Tx, targetID uuid.UUID) ([]uuid.UUID, error) {
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT forge_instance_id FROM source_accounts
		WHERE person_id = $1 ORDER BY forge_instance_id`, targetID)
	if err != nil {
		return nil, fmt.Errorf("load merge collection forges: %w", err)
	}
	forgeIDs := make([]uuid.UUID, 0)
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan merge collection forge: %w", err)
		}
		forgeIDs = append(forgeIDs, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate merge collection forges: %w", err)
	}
	rows.Close()
	jobIDs := make([]uuid.UUID, 0, len(forgeIDs))
	for _, forgeID := range forgeIDs {
		profile, err := profileForForge(ctx, tx, forgeID)
		if err != nil {
			return nil, err
		}
		var login string
		var createdAt *time.Time
		if err := tx.QueryRow(ctx, `
			SELECT login, account_created_at FROM source_accounts
			WHERE forge_instance_id = $1 AND person_id = $2`, forgeID, targetID).Scan(&login, &createdAt); err != nil {
			return nil, fmt.Errorf("load merge collection account: %w", err)
		}
		jobID := uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO jobs
				(id, person_id, forge_instance_id, source_key, status, scan_mode,
				 onboarding_login, window_start, window_end)
			VALUES ($1, $2, $3, $4, 'queued', 'backfill', $5, $6, now())`,
			jobID, targetID, forgeID, profile.Key, login, createdAt); err != nil {
			return nil, fmt.Errorf("enqueue merge collection: %w", err)
		}
		jobIDs = append(jobIDs, jobID)
	}
	return jobIDs, nil
}
