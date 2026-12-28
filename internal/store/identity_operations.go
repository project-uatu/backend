// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	IdentityOperationMerge         = "merge"
	IdentityOperationSplit         = "split"
	IdentityOperationRename        = "rename"
	IdentityOperationClaim         = "claim"
	IdentityOperationTakedown      = "takedown"
	IdentityOperationExport        = "export"
	IdentityOperationDownload      = "download"
	IdentityOperationRedact        = "redact"
	IdentityOperationDelete        = "delete"
	IdentityOperationDeletionCheck = "deletion_check"
	IdentityOperationRetention     = "retention"
)

// IdentityOperationInput describes one idempotent identity operation. Request
// must be canonical JSON so semantically identical requests have the same hash.
// Evidence is safe audit metadata; raw identity values belong in identity claims,
// not in the operation evidence or result.
type IdentityOperationInput struct {
	Kind           string
	PersonID       uuid.UUID
	TargetPersonID uuid.UUID
	IdempotencyKey string
	Actor          string
	RequestID      string
	Evidence       json.RawMessage
	Request        json.RawMessage
}

// IdentityOperation is the durable audit record for an identity operation.
type IdentityOperation struct {
	ID                uuid.UUID
	Kind              string
	PersonID          uuid.UUID
	TargetPersonID    uuid.UUID
	IdempotencyKey    string
	Actor             string
	RequestID         string
	Evidence          json.RawMessage
	Result            json.RawMessage
	CreatedAt         time.Time
	NormalizerVersion int
	requestHash       string
}

// IdentityOperationResult is the stored result of an operation. Replayed is
// true when the operation was already committed and the callback was not run.
type IdentityOperationResult struct {
	Operation IdentityOperation
	Replayed  bool
}

// IdentityOperationFunc executes an operation inside the supplied transaction.
// It must not start another transaction or perform upstream I/O. It may set the
// operation's target person when an operation creates one, such as a split.
type IdentityOperationFunc func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error)

type identityOperationScanner interface {
	Scan(dest ...any) error
}

const identityOperationColumns = `
	id, kind, person_id, COALESCE(target_person_id, '00000000-0000-0000-0000-000000000000'),
	$2::text, request_hash, coalesce(actor,''), coalesce(request_id,''), coalesce(evidence,'{}'),
	result, created_at, normalizer_version`

func scanIdentityOperation(row identityOperationScanner) (IdentityOperation, error) {
	var operation IdentityOperation
	var evidence, result []byte
	var createdAt *time.Time
	if err := row.Scan(&operation.ID, &operation.Kind, &operation.PersonID, &operation.TargetPersonID,
		&operation.IdempotencyKey, &operation.requestHash, &operation.Actor, &operation.RequestID,
		&evidence, &result, &createdAt, &operation.NormalizerVersion); err != nil {
		return IdentityOperation{}, err
	}
	operation.Evidence = append(json.RawMessage(nil), evidence...)
	operation.Result = append(json.RawMessage(nil), result...)
	if createdAt != nil {
		operation.CreatedAt = createdAt.UTC()
	}
	return operation, nil
}

func identityOperationRequestHash(input IdentityOperationInput) (string, error) {
	fingerprint, err := json.Marshal(struct {
		Request        json.RawMessage `json:"request"`
		TargetPersonID uuid.UUID       `json:"target_person_id"`
	}{Request: input.Request, TargetPersonID: input.TargetPersonID})
	if err != nil {
		return "", fmt.Errorf("encode identity operation fingerprint: %w", err)
	}
	hash := sha256.Sum256(fingerprint)
	return hex.EncodeToString(hash[:]), nil
}

func normalizeIdentityOperationInput(input IdentityOperationInput) (IdentityOperationInput, string, error) {
	switch input.Kind {
	case IdentityOperationMerge, IdentityOperationSplit, IdentityOperationRename, IdentityOperationClaim,
		IdentityOperationTakedown, IdentityOperationExport, IdentityOperationDownload, IdentityOperationRedact,
		IdentityOperationDelete, IdentityOperationDeletionCheck, IdentityOperationRetention:
	default:
		return IdentityOperationInput{}, "", errors.New("unsupported identity operation kind")
	}
	if input.PersonID == uuid.Nil {
		return IdentityOperationInput{}, "", errors.New("identity operation requires a person")
	}
	if input.TargetPersonID == input.PersonID && input.TargetPersonID != uuid.Nil {
		return IdentityOperationInput{}, "", errors.New("identity operation target must differ from its source")
	}
	if input.IdempotencyKey == "" || len(input.IdempotencyKey) > 200 ||
		strings.TrimSpace(input.IdempotencyKey) != input.IdempotencyKey ||
		strings.ContainsRune(input.IdempotencyKey, '\x00') {
		return IdentityOperationInput{}, "", errors.New("identity operation idempotency key must contain 1 to 200 bytes")
	}
	if input.Actor == "" {
		input.Actor = "api"
	}
	if len(input.Request) == 0 {
		input.Request = json.RawMessage(`{}`)
	}
	if !json.Valid(input.Request) {
		return IdentityOperationInput{}, "", errors.New("identity operation request must be valid JSON")
	}
	if len(input.Evidence) == 0 {
		input.Evidence = json.RawMessage(`{}`)
	}
	if !json.Valid(input.Evidence) {
		return IdentityOperationInput{}, "", errors.New("identity operation evidence must be valid JSON")
	}
	requestHash, err := identityOperationRequestHash(input)
	if err != nil {
		return IdentityOperationInput{}, "", err
	}
	return input, requestHash, nil
}

func identityOperationTarget(value uuid.UUID) any {
	if value == uuid.Nil {
		return nil
	}
	return value
}

func lockIdentityOperationPeople(ctx context.Context, tx pgx.Tx, input IdentityOperationInput) error {
	ids := []uuid.UUID{input.PersonID}
	if input.TargetPersonID != uuid.Nil && input.TargetPersonID != input.PersonID {
		ids = append(ids, input.TargetPersonID)
	}
	rows, err := tx.Query(ctx, `
		SELECT id FROM persons WHERE id = ANY($1) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		return fmt.Errorf("lock identity operation people: %w", err)
	}
	locked, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return fmt.Errorf("read identity operation people: %w", err)
	}
	present := make(map[uuid.UUID]bool, len(locked))
	for _, id := range locked {
		present[id] = true
	}
	if !present[input.PersonID] {
		return fmt.Errorf("person %s: %w", input.PersonID, ErrNotFound)
	}
	if input.TargetPersonID != uuid.Nil && !present[input.TargetPersonID] {
		return fmt.Errorf("person %s: %w", input.TargetPersonID, ErrNotFound)
	}
	return nil
}

// ExecuteIdentityOperation runs one audited identity operation atomically with
// its idempotency record. A repeated key with the same operation returns the
// stored result without invoking the callback; a different operation returns
// ErrIdempotencyConflict. The global identity lock also serializes first tries.
func (s *Store) ExecuteIdentityOperation(
	ctx context.Context, input IdentityOperationInput, fn IdentityOperationFunc,
) (result IdentityOperationResult, operationErr error) {
	input, requestHash, err := normalizeIdentityOperationInput(input)
	if err != nil {
		return IdentityOperationResult{}, err
	}
	if fn == nil {
		return IdentityOperationResult{}, errors.New("identity operation callback is required")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return IdentityOperationResult{}, fmt.Errorf("begin identity operation: %w", err)
	}
	defer rollbackTx(ctx, tx, "identity operation", &operationErr)
	if err := lockEventIdentityChanges(ctx, tx); err != nil {
		return IdentityOperationResult{}, err
	}
	if err := lockIdentityOperationPeople(ctx, tx, input); err != nil {
		return IdentityOperationResult{}, err
	}
	existing, err := scanIdentityOperation(tx.QueryRow(ctx, `
		SELECT `+identityOperationColumns+`
		FROM identity_operations
		WHERE person_id = $1
		  AND coalesce(key_fingerprint, privacy_operation_key(person_id,idempotency_key)) = privacy_operation_key($1,$2)
		FOR UPDATE`, input.PersonID, input.IdempotencyKey))
	if err == nil {
		targetMatches := existing.TargetPersonID == input.TargetPersonID
		if input.Kind == IdentityOperationSplit && input.TargetPersonID == uuid.Nil {
			// A split may create its target during the first execution. The
			// stored target is then the result of that same operation.
			targetMatches = true
		}
		if existing.Kind != input.Kind || !targetMatches || existing.requestHash != requestHash {
			return IdentityOperationResult{}, fmt.Errorf("%w: identity operation differs", ErrIdempotencyConflict)
		}
		return IdentityOperationResult{Operation: existing, Replayed: true}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return IdentityOperationResult{}, fmt.Errorf("load identity operation: %w", err)
	}
	switch input.Kind {
	case IdentityOperationMerge, IdentityOperationSplit, IdentityOperationRename, IdentityOperationClaim:
		for _, id := range []uuid.UUID{input.PersonID, input.TargetPersonID} {
			if id != uuid.Nil {
				if err := checkPersonAvailable(ctx, tx, id); err != nil {
					return IdentityOperationResult{}, err
				}
			}
		}
	}

	operation := IdentityOperation{
		ID: uuid.New(), Kind: input.Kind, PersonID: input.PersonID,
		TargetPersonID: input.TargetPersonID, IdempotencyKey: input.IdempotencyKey,
		Actor: input.Actor, RequestID: input.RequestID,
		Evidence: append(json.RawMessage(nil), input.Evidence...),
		Result:   json.RawMessage(`{}`), requestHash: requestHash,
	}
	if err := tx.QueryRow(ctx, `SELECT nextval('identity_normalizer_version_seq')`).Scan(&operation.NormalizerVersion); err != nil {
		return IdentityOperationResult{}, fmt.Errorf("allocate identity normalization version: %w", err)
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO identity_operations
			(id, kind, person_id, target_person_id, idempotency_key, request_hash,
			 actor, request_id, evidence, normalizer_version)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		RETURNING created_at`,
		operation.ID, operation.Kind, operation.PersonID, identityOperationTarget(operation.TargetPersonID),
		operation.IdempotencyKey, operation.requestHash, operation.Actor, operation.RequestID,
		operation.Evidence, operation.NormalizerVersion).Scan(&operation.CreatedAt); err != nil {
		return IdentityOperationResult{}, fmt.Errorf("record identity operation: %w", err)
	}
	operation.CreatedAt = operation.CreatedAt.UTC()
	operationID, createdAt, normalizerVersion := operation.ID, operation.CreatedAt, operation.NormalizerVersion
	resultJSON, err := fn(ctx, tx, &operation)
	if err != nil {
		return IdentityOperationResult{}, err
	}
	if operation.ID != operationID || operation.Kind != input.Kind || operation.PersonID != input.PersonID ||
		operation.IdempotencyKey != input.IdempotencyKey || operation.Actor != input.Actor ||
		operation.RequestID != input.RequestID || operation.requestHash != requestHash ||
		operation.NormalizerVersion != normalizerVersion ||
		!operation.CreatedAt.Equal(createdAt) || !bytes.Equal(operation.Evidence, input.Evidence) {
		return IdentityOperationResult{}, errors.New("identity operation callback changed immutable fields")
	}
	if operation.TargetPersonID == operation.PersonID {
		return IdentityOperationResult{}, errors.New("identity operation target must differ from its source")
	}
	if input.Kind != IdentityOperationSplit || input.TargetPersonID != uuid.Nil {
		if operation.TargetPersonID != input.TargetPersonID {
			return IdentityOperationResult{}, errors.New("identity operation callback changed the target")
		}
	} else if operation.TargetPersonID == uuid.Nil {
		return IdentityOperationResult{}, errors.New("split operation requires a target")
	}
	if len(resultJSON) == 0 {
		resultJSON = json.RawMessage(`{}`)
	}
	if !json.Valid(resultJSON) {
		return IdentityOperationResult{}, errors.New("identity operation result must be valid JSON")
	}
	operation.Result = append(json.RawMessage(nil), resultJSON...)
	if _, err := tx.Exec(ctx, `
		UPDATE identity_operations SET target_person_id = $2, result = $3 WHERE id = $1`,
		operation.ID, identityOperationTarget(operation.TargetPersonID), operation.Result); err != nil {
		return IdentityOperationResult{}, fmt.Errorf("store identity operation result: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return IdentityOperationResult{}, fmt.Errorf("commit identity operation: %w", err)
	}
	return IdentityOperationResult{Operation: operation}, nil
}
