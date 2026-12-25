// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func identityOperationJSONEqual(t *testing.T, a, b json.RawMessage) bool {
	t.Helper()
	var left, right any
	if err := json.Unmarshal(a, &left); err != nil {
		t.Fatalf("decode first JSON result: %v", err)
	}
	if err := json.Unmarshal(b, &right); err != nil {
		t.Fatalf("decode replayed JSON result: %v", err)
	}
	return reflect.DeepEqual(left, right)
}

func TestStoreExecuteIdentityOperationIdempotentReplay(t *testing.T) {
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	input := IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: person.ID, IdempotencyKey: "claim-1",
		Actor: "api", RequestID: "request-1", Request: json.RawMessage(`{"kind":"login","value":"octocat"}`),
		Evidence: json.RawMessage(`{"source":"test"}`),
	}
	calls := 0
	callback := func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		calls++
		return json.RawMessage(`{"ok":true}`), nil
	}
	first, err := s.ExecuteIdentityOperation(t.Context(), input, callback)
	if err != nil {
		t.Fatalf("ExecuteIdentityOperation(first): %v", err)
	}
	if first.Replayed || first.Operation.ID == uuid.Nil || first.Operation.PersonID != person.ID {
		t.Errorf("first result = %+v, want a new operation for the person", first)
	}
	second, err := s.ExecuteIdentityOperation(t.Context(), input, callback)
	if err != nil {
		t.Fatalf("ExecuteIdentityOperation(replay): %v", err)
	}
	if !second.Replayed || second.Operation.ID != first.Operation.ID ||
		!identityOperationJSONEqual(t, second.Operation.Result, first.Operation.Result) {
		t.Errorf("replay = %+v, want the original operation and result", second)
	}
	if calls != 1 {
		t.Errorf("callback calls = %d, want 1", calls)
	}

	changed := input
	changed.Request = json.RawMessage(`{"kind":"login","value":"other"}`)
	if _, err := s.ExecuteIdentityOperation(t.Context(), changed, callback); !errors.Is(err, ErrIdempotencyConflict) {
		t.Errorf("changed request error = %v, want ErrIdempotencyConflict", err)
	}
	changed = input
	changed.Kind = IdentityOperationRename
	if _, err := s.ExecuteIdentityOperation(t.Context(), changed, callback); !errors.Is(err, ErrIdempotencyConflict) {
		t.Errorf("changed kind error = %v, want ErrIdempotencyConflict", err)
	}
	if calls != 1 {
		t.Errorf("callback calls after conflicts = %d, want 1", calls)
	}
}

func TestStoreExecuteIdentityOperationSplitTargetReplay(t *testing.T) {
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	target := uuid.New()
	input := IdentityOperationInput{
		Kind: IdentityOperationSplit, PersonID: person.ID, IdempotencyKey: "split-1",
		Request: json.RawMessage(`{"identity_keys":["key-1"]}`),
	}
	calls := 0
	callback := func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
		calls++
		if _, err := tx.Exec(ctx, `INSERT INTO persons (id) VALUES ($1)`, target); err != nil {
			return nil, err
		}
		operation.TargetPersonID = target
		return json.RawMessage(`{"ok":true}`), nil
	}
	first, err := s.ExecuteIdentityOperation(t.Context(), input, callback)
	if err != nil {
		t.Fatalf("ExecuteIdentityOperation(split): %v", err)
	}
	if first.Operation.TargetPersonID != target {
		t.Errorf("target = %s, want %s", first.Operation.TargetPersonID, target)
	}
	second, err := s.ExecuteIdentityOperation(t.Context(), input, callback)
	if err != nil {
		t.Fatalf("ExecuteIdentityOperation(split replay): %v", err)
	}
	if !second.Replayed || second.Operation.TargetPersonID != target || calls != 1 {
		t.Errorf("split replay = %+v with %d calls, want the stored target and one callback", second, calls)
	}
}

func TestStoreExecuteIdentityOperationRollbackAllowsRetry(t *testing.T) {
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	input := IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: person.ID, IdempotencyKey: "retry-1",
		Request: json.RawMessage(`{"kind":"email","value":"writer@example.com"}`),
	}
	callback := func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		return nil, errors.New("operation failed")
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, callback); err == nil {
		t.Fatal("ExecuteIdentityOperation() error = nil, want callback failure")
	}
	var count int
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM identity_operations`).Scan(&count); err != nil {
		t.Fatalf("count operations: %v", err)
	}
	if count != 0 {
		t.Errorf("operation rows after rollback = %d, want 0", count)
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), input, func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	}); err != nil {
		t.Fatalf("ExecuteIdentityOperation(retry): %v", err)
	}
}

func TestStoreExecuteIdentityOperationConcurrentReplay(t *testing.T) {
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	input := IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: person.ID, IdempotencyKey: "concurrent-1",
		Request: json.RawMessage(`{"kind":"login","value":"octocat"}`),
	}
	var calls atomic.Int32
	type outcome struct {
		id  uuid.UUID
		err error
	}
	outcomes := make(chan outcome, 5)
	start := make(chan struct{})
	for range 5 {
		go func() {
			<-start
			result, err := s.ExecuteIdentityOperation(t.Context(), input, func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
				calls.Add(1)
				return json.RawMessage(`{"ok":true}`), nil
			})
			if err != nil {
				outcomes <- outcome{err: err}
				return
			}
			outcomes <- outcome{id: result.Operation.ID}
		}()
	}
	close(start)
	var id uuid.UUID
	for range 5 {
		result := <-outcomes
		if result.err != nil {
			t.Fatalf("ExecuteIdentityOperation(concurrent): %v", result.err)
		}
		if id == uuid.Nil {
			id = result.id
		} else if result.id != id {
			t.Errorf("operation ID = %s, want %s", result.id, id)
		}
	}
	if calls.Load() != 1 {
		t.Errorf("callback calls = %d, want 1", calls.Load())
	}
}

func TestStoreExecuteIdentityOperationValidatesInput(t *testing.T) {
	s := &Store{}
	callback := func(context.Context, pgx.Tx, *IdentityOperation) (json.RawMessage, error) {
		return json.RawMessage(`{}`), nil
	}
	tests := []struct {
		name  string
		input IdentityOperationInput
	}{
		{name: "kind", input: IdentityOperationInput{Kind: "unknown", PersonID: uuid.New(), IdempotencyKey: "key"}},
		{name: "person", input: IdentityOperationInput{Kind: IdentityOperationClaim, IdempotencyKey: "key"}},
		{name: "key", input: IdentityOperationInput{Kind: IdentityOperationClaim, PersonID: uuid.New(), IdempotencyKey: " bad "}},
		{name: "request", input: IdentityOperationInput{Kind: IdentityOperationClaim, PersonID: uuid.New(), IdempotencyKey: "key", Request: json.RawMessage(`{`)}},
		{name: "evidence", input: IdentityOperationInput{Kind: IdentityOperationClaim, PersonID: uuid.New(), IdempotencyKey: "key", Evidence: json.RawMessage(`{`)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := s.ExecuteIdentityOperation(t.Context(), tt.input, callback); err == nil {
				t.Error("ExecuteIdentityOperation() error = nil, want validation error")
			}
		})
	}
	if _, err := s.ExecuteIdentityOperation(t.Context(), IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: uuid.New(), IdempotencyKey: "key",
	}, nil); err == nil {
		t.Error("ExecuteIdentityOperation(nil callback) error = nil, want validation error")
	}
}
