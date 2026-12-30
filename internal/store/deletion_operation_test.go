// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestAdvancePrivacyDeletionValidation(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "batch", Actor: "api", RequestID: "req"}
	req := DeletionRequest{ExpectedVersion: 1, Reason: "case"}
	if _, _, err := f.s.AdvancePrivacyDeletion(ctx, op, req); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing takedown: %v", err)
	}
	seedCleanupDrill(t, f, false, 366)
	for _, bad := range []DeletionRequest{
		{Reason: "case"}, {ExpectedVersion: 1, Reason: " "}, {ExpectedVersion: 1, Reason: "a\x00b"},
		{ExpectedVersion: 1, Reason: strings.Repeat("é", 251)},
	} {
		if _, _, err := f.s.AdvancePrivacyDeletion(ctx, op, bad); !errors.Is(err, ErrInvalidRetention) {
			t.Fatalf("invalid request: %v", err)
		}
	}
	for _, change := range []func(*IdentityOperationInput){
		func(o *IdentityOperationInput) { o.Kind = IdentityOperationDeletionCheck },
		func(o *IdentityOperationInput) { o.TargetPersonID = uuid.New() },
		func(o *IdentityOperationInput) { o.Actor = "" },
		func(o *IdentityOperationInput) { o.RequestID = "" },
	} {
		bad := op
		change(&bad)
		if _, _, err := f.s.AdvancePrivacyDeletion(ctx, bad, req); !errors.Is(err, ErrInvalidRetention) {
			t.Fatalf("invalid operation: %v", err)
		}
	}
	stale := req
	stale.ExpectedVersion++
	if _, _, err := f.s.AdvancePrivacyDeletion(ctx, op, stale); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("stale version: %v", err)
	}
	if _, _, err := f.s.CheckPrivacyDeletion(ctx, op, DeletionCheckRequest(req)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.AdvancePrivacyDeletion(ctx, op, req); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("reused check key: %v", err)
	}
	if countRows(t, f.s, `SELECT count(*) FROM identity_operations WHERE kind = 'delete'`) != 0 ||
		countRows(t, f.s, `SELECT count(*) FROM privacy_derived_batches`) != 0 {
		t.Fatal("rejected attempt recorded or advanced deletion")
	}
}

func TestAdvancePrivacyDeletionReplay(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, true, 366)
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "paused", Actor: "api", RequestID: "first"}
	req := DeletionRequest{ExpectedVersion: 1, Reason: " case-42 "}
	first, replay, err := f.s.AdvancePrivacyDeletion(ctx, op, req)
	if err != nil || replay || first.OperationID == uuid.Nil || first.Outcome != "held" {
		t.Fatalf("held: %+v, %t, %v", first, replay, err)
	}
	if countRows(t, f.s, `SELECT count(*) FROM identity_operations WHERE id = $1 AND kind = 'delete'
		AND actor = 'api' AND request_id = 'first' AND evidence = '{"reason":"case-42","expected_version":1}'
		AND result = jsonb_build_object('operation_id',id,'outcome','held')`, first.OperationID) != 1 {
		t.Fatal("missing audit metadata or unsafe result")
	}
	release := true
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "release"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", ReleaseHold: &release}); err != nil {
		t.Fatal(err)
	}
	op.RequestID = "retry"
	req.Reason = "case-42"
	checkReplay := func() {
		t.Helper()
		got, repeated, err := f.s.AdvancePrivacyDeletion(ctx, op, req)
		if err != nil || !repeated || got != first {
			t.Fatalf("replay: %+v, %t, %v", got, repeated, err)
		}
		for _, changed := range []DeletionRequest{{ExpectedVersion: 2, Reason: req.Reason}, {ExpectedVersion: 1, Reason: "other"}} {
			if _, _, err := f.s.AdvancePrivacyDeletion(ctx, op, changed); !errors.Is(err, ErrIdempotencyConflict) {
				t.Fatalf("changed request: %v", err)
			}
		}
		if _, _, err := f.s.CheckPrivacyDeletion(ctx, op, DeletionCheckRequest(req)); !errors.Is(err, ErrIdempotencyConflict) {
			t.Fatalf("reused deletion key: %v", err)
		}
	}
	checkReplay()
	if _, _, err := f.s.RedactPrivacyCopies(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "redact"}, "case"); err != nil {
		t.Fatal(err)
	}
	runDeletionOperations(t, f, 2, "derived_complete", "more", "more", "more", "complete", "complete")
	checkReplay()
	if countRows(t, f.s, `SELECT count(*) FROM identity_operations WHERE evidence IS NOT NULL OR created_at IS NOT NULL
		OR actor IS NOT NULL OR request_id IS NOT NULL OR idempotency_key IS NOT NULL`) != 0 {
		t.Fatal("expired evidence or fresh request details remain")
	}
	restoreCleanup(t, f, "audit")
}

func runDeletionOperations(t *testing.T, f identityNormalizationFixture, version int64, outcomes ...string) {
	t.Helper()
	req := DeletionRequest{ExpectedVersion: version, Reason: "case"}
	for i, want := range outcomes {
		op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: uuid.NewString(), Actor: "api", RequestID: uuid.NewString()}
		got, replay, err := f.s.AdvancePrivacyDeletion(t.Context(), op, req)
		if err != nil || replay || got.Outcome != want || got.OperationID == uuid.Nil {
			t.Fatalf("batch %d: %+v, %t, %v; want %s", i, got, replay, err, want)
		}
		op.RequestID = uuid.NewString()
		again, replay, err := f.s.AdvancePrivacyDeletion(t.Context(), op, req)
		if err != nil || !replay || again != got {
			t.Fatalf("batch %d replay: %+v, %t, %v", i, again, replay, err)
		}
	}
}

func TestAdvancePrivacyDeletionDeadlines(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, false, 91)
	runDeletionOperations(t, f, 1, "derived_complete", "more", "more", "more", "raw_complete", "early")
	if countRows(t, f.s, `SELECT count(*) FROM identity_operations WHERE evidence IS NOT NULL OR created_at IS NULL`) != 0 {
		t.Fatal("raw deadline retained evidence or expired accountability")
	}
}

func TestAdvancePrivacyDeletionRollbackAndRetry(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, false, 366)
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "batch", Actor: "api", RequestID: "req"}
	req := DeletionRequest{ExpectedVersion: 1, Reason: "case"}
	// Fail the final receipt write after the stage has already removed data.
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE identity_operations ADD CONSTRAINT reject_result
		CHECK (kind <> 'delete' OR result = '{}'::jsonb)`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.AdvancePrivacyDeletion(ctx, op, req); err == nil {
		t.Fatal("expected receipt failure")
	}
	if countRows(t, f.s, `SELECT count(*) FROM jobs WHERE NOT EXISTS (SELECT 1 FROM privacy_derived_batches)
		AND NOT EXISTS (SELECT 1 FROM identity_operations WHERE kind = 'delete')`) != 1 {
		t.Fatal("receipt failure committed partial deletion")
	}
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE identity_operations DROP CONSTRAINT reject_result`); err != nil {
		t.Fatal(err)
	}
	type attempt struct {
		receipt DeletionReceipt
		replay  bool
		err     error
	}
	results := make(chan attempt, 2)
	for range 2 {
		go func() {
			got, replay, err := f.s.AdvancePrivacyDeletion(ctx, op, req)
			results <- attempt{got, replay, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.replay == b.replay || a.receipt != b.receipt || a.receipt.Outcome != "derived_complete" {
		t.Fatalf("concurrent retries: %+v, %+v", a, b)
	}
	if countRows(t, f.s, `SELECT count(*) FROM privacy_derived_batches WHERE complete
		AND NOT EXISTS (SELECT 1 FROM privacy_raw_batches)`) != 1 {
		t.Fatal("retry advanced a second stage")
	}
}
