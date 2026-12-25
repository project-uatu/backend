// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestStoreExecuteIdentityOperationBindsOriginalTarget(t *testing.T) {
	s := testStore(t)
	source, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(source): %v", err)
	}
	target, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(target): %v", err)
	}
	input := IdentityOperationInput{
		Kind: IdentityOperationSplit, PersonID: source.ID, IdempotencyKey: "split-generated",
		Request: json.RawMessage(`{"identity_keys":["key-1"]}`),
	}
	callback := func(_ context.Context, _ pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
		operation.TargetPersonID = target.ID
		return json.RawMessage(`{"ok":true}`), nil
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, callback); err != nil {
		t.Fatalf("ExecuteIdentityOperation(generated target): %v", err)
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, callback); err != nil {
		t.Fatalf("ExecuteIdentityOperation(generated target replay): %v", err)
	}
	withTarget := input
	withTarget.TargetPersonID = target.ID
	if _, err := s.ExecuteIdentityOperation(t.Context(), withTarget, callback); !errors.Is(err, ErrIdempotencyConflict) {
		t.Errorf("retry with an explicit target error = %v, want ErrIdempotencyConflict", err)
	}

	explicit := input
	explicit.IdempotencyKey = "split-explicit"
	explicit.TargetPersonID = target.ID
	explicitCallback := func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), explicit, explicitCallback); err != nil {
		t.Fatalf("ExecuteIdentityOperation(explicit target): %v", err)
	}
	withoutTarget := explicit
	withoutTarget.TargetPersonID = uuid.Nil
	if _, err := s.ExecuteIdentityOperation(t.Context(), withoutTarget, explicitCallback); !errors.Is(err, ErrIdempotencyConflict) {
		t.Errorf("retry without the original target error = %v, want ErrIdempotencyConflict", err)
	}
}

func TestStoreExecuteIdentityOperationValidatesCallbackTarget(t *testing.T) {
	tests := []struct {
		name        string
		kind        string
		inputTarget bool
		mutate      func(*IdentityOperation, uuid.UUID, uuid.UUID)
	}{
		{name: "replace explicit target", kind: IdentityOperationSplit, inputTarget: true,
			mutate: func(operation *IdentityOperation, _, replacement uuid.UUID) { operation.TargetPersonID = replacement }},
		{name: "add target to claim", kind: IdentityOperationClaim,
			mutate: func(operation *IdentityOperation, _, replacement uuid.UUID) { operation.TargetPersonID = replacement }},
		{name: "set source as target", kind: IdentityOperationSplit,
			mutate: func(operation *IdentityOperation, _, _ uuid.UUID) { operation.TargetPersonID = operation.PersonID }},
		{name: "missing split target", kind: IdentityOperationSplit,
			mutate: func(_ *IdentityOperation, _, _ uuid.UUID) {}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testStore(t)
			source, err := s.CreatePerson(t.Context(), nil)
			if err != nil {
				t.Fatalf("CreatePerson(source): %v", err)
			}
			target, err := s.CreatePerson(t.Context(), nil)
			if err != nil {
				t.Fatalf("CreatePerson(target): %v", err)
			}
			replacement, err := s.CreatePerson(t.Context(), nil)
			if err != nil {
				t.Fatalf("CreatePerson(replacement): %v", err)
			}
			input := IdentityOperationInput{
				Kind: tt.kind, PersonID: source.ID, IdempotencyKey: "target-validation",
				Request: json.RawMessage(`{"identity_keys":["key-1"]}`),
			}
			if tt.inputTarget {
				input.TargetPersonID = target.ID
			}
			_, err = s.ExecuteIdentityOperation(t.Context(), input, func(_ context.Context, _ pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
				tt.mutate(operation, target.ID, replacement.ID)
				return json.RawMessage(`{"ok":true}`), nil
			})
			if err == nil {
				t.Fatal("ExecuteIdentityOperation() error = nil, want target validation error")
			}
			var count int
			if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM identity_operations`).Scan(&count); err != nil {
				t.Fatalf("count operations: %v", err)
			}
			if count != 0 {
				t.Errorf("operation rows after rejected callback = %d, want 0", count)
			}
		})
	}
}

func TestStoreExecuteIdentityOperationMissingPeople(t *testing.T) {
	s := testStore(t)
	callback := func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}
	missingSource := uuid.New()
	input := IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: missingSource, IdempotencyKey: "missing-source",
		Request: json.RawMessage(`{}`),
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, callback); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing source error = %v, want ErrNotFound", err)
	}
	source, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(source): %v", err)
	}
	input = IdentityOperationInput{
		Kind: IdentityOperationMerge, PersonID: source.ID, TargetPersonID: uuid.New(), IdempotencyKey: "missing-target",
		Request: json.RawMessage(`{}`),
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, callback); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing target error = %v, want ErrNotFound", err)
	}
}

func TestStoreIdentityOperationsRestrictPersonDeletion(t *testing.T) {
	s := testStore(t)
	source, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(source): %v", err)
	}
	target, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(target): %v", err)
	}
	input := IdentityOperationInput{
		Kind: IdentityOperationMerge, PersonID: source.ID, TargetPersonID: target.ID, IdempotencyKey: "delete-restrict",
		Request: json.RawMessage(`{}`),
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}); err != nil {
		t.Fatalf("ExecuteIdentityOperation: %v", err)
	}
	if err := s.DeletePerson(t.Context(), target.ID); err == nil {
		t.Error("DeletePerson(target) error = nil, want audit reference to restrict deletion")
	}
	if err := s.DeletePerson(t.Context(), source.ID); err == nil {
		t.Error("DeletePerson(source) error = nil, want audit reference to restrict deletion")
	}
	var operations, sourceRows, targetRows int
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM identity_operations`).Scan(&operations); err != nil {
		t.Fatalf("count operations: %v", err)
	}
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM persons WHERE id = $1`, source.ID).Scan(&sourceRows); err != nil {
		t.Fatalf("count source: %v", err)
	}
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM persons WHERE id = $1`, target.ID).Scan(&targetRows); err != nil {
		t.Fatalf("count target: %v", err)
	}
	if operations != 1 || sourceRows != 1 || targetRows != 1 {
		t.Errorf("operations/source/target = %d/%d/%d, want 1/1/1", operations, sourceRows, targetRows)
	}
}
