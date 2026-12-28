// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRetentionChangeValidation(t *testing.T) {
	release, no := true, false
	until := time.Now()
	for _, change := range []RetentionChange{
		{ExpectedVersion: 1, Reason: "case"},
		{ExpectedVersion: 1, Reason: "case", ReleaseHold: &no},
		{ExpectedVersion: 1, Reason: "case", ReleaseHold: &release, HoldUntil: &until},
		{ExpectedVersion: 1, Reason: "case", Policy: &PrivacyRetentionPolicy{RawDays: 90}},
		{ExpectedVersion: 1, Reason: "case", Policy: &PrivacyRetentionPolicy{DerivedDays: 3, RawDays: 2, AuditDays: 4, BackupDays: 1}},
		{ExpectedVersion: 1, Reason: "case", Policy: &PrivacyRetentionPolicy{DerivedDays: 1, RawDays: 3, AuditDays: 2, BackupDays: 1}},
		{ExpectedVersion: 1, Reason: "case", Policy: &PrivacyRetentionPolicy{DerivedDays: 1, RawDays: 2, AuditDays: 3, BackupDays: 36501}},
		{ExpectedVersion: 1, HoldUntil: &until},
		{Reason: "case", HoldUntil: &until},
	} {
		if _, err := change.action(); !errors.Is(err, ErrInvalidRetention) {
			t.Errorf("change %+v: %v, want invalid retention", change, err)
		}
	}
}

func TestPrivacyRetentionLifecycle(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	op := IdentityOperationInput{PersonID: id, Actor: "api", RequestID: "req-42", IdempotencyKey: "hold"}
	until := time.Now().UTC().Add(7 * 24 * time.Hour).Truncate(time.Microsecond)
	hold := RetentionChange{ExpectedVersion: 1, Reason: "case-42", HoldUntil: &until}
	if _, err := f.s.PrivacyRetention(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("read before takedown: %v", err)
	}
	if _, _, err := f.s.ChangePrivacyRetention(ctx, op, hold); !errors.Is(err, ErrNotFound) {
		t.Fatalf("hold before takedown: %v", err)
	}
	td, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "remove"}, PersonID: id, Reason: "case-42",
	})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := f.s.PrivacyRetention(ctx, id)
	if err != nil || initial.Version != 1 || initial.OperationID != td.OperationID || initial.Policy != defaultPrivacyRetentionPolicy() {
		t.Fatalf("initial schedule: %+v, %v", initial, err)
	}
	past := until.Add(-8 * 24 * time.Hour)
	expired := hold
	expired.HoldUntil = &past
	if _, _, err := f.s.ChangePrivacyRetention(ctx, op, expired); !errors.Is(err, ErrExpiredHold) {
		t.Fatalf("past hold: %v", err)
	}
	held, replay, err := f.s.ChangePrivacyRetention(ctx, op, hold)
	if err != nil || replay || held.Version != 2 || held.HoldUntil == nil || !held.HoldUntil.Equal(until) {
		t.Fatalf("hold: %+v, replay=%t, %v", held, replay, err)
	}
	policy := PrivacyRetentionPolicy{DerivedDays: 2, RawDays: 40, AuditDays: 180, BackupDays: 10}
	replace := RetentionChange{ExpectedVersion: 2, Reason: "case-43", Policy: &policy}
	if _, _, err := f.s.ChangePrivacyRetention(ctx, op, replace); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("key reuse: %v", err)
	}
	edit := op
	edit.IdempotencyKey = "replace"
	updated, _, err := f.s.ChangePrivacyRetention(ctx, edit, replace)
	if err != nil || updated.Version != 3 || updated.Policy != policy || updated.HoldUntil == nil ||
		!updated.HoldUntil.Equal(until) || !updated.DerivedDue.Equal(td.TakedownAt.AddDate(0, 0, 2)) ||
		!updated.RawDue.Equal(td.TakedownAt.AddDate(0, 0, 40)) || !updated.AuditDue.Equal(td.TakedownAt.AddDate(0, 0, 180)) {
		t.Fatalf("replacement: %+v, %v", updated, err)
	}
	edit.IdempotencyKey = "release"
	yes := true
	release := RetentionChange{Reason: "case-44", ExpectedVersion: 3, ReleaseHold: &yes}
	released, _, err := f.s.ChangePrivacyRetention(ctx, edit, release)
	if err != nil || released.Version != 4 || released.HoldUntil != nil || released.Policy != policy {
		t.Fatalf("release: %+v, %v", released, err)
	}
	old, replay, err := f.s.ChangePrivacyRetention(ctx, op, hold)
	if err != nil || !replay || old.OperationID != held.OperationID || old.Version != 2 || old.HoldUntil == nil {
		t.Fatalf("replay: %+v, replay=%t, %v", old, replay, err)
	}
	current, err := f.s.PrivacyRetention(ctx, id)
	if err != nil || current != released {
		t.Fatalf("current after replay: %+v, %v", current, err)
	}
	var valid bool
	if err := f.s.db.QueryRow(ctx, `
		SELECT i.revision = 4 AND ps.legal_hold_until IS NULL AND ps.retention_policy = $2
		       AND o.actor = 'api' AND o.request_id = 'req-42' AND o.kind = 'retention'
		       AND o.evidence->>'reason' = 'case-42' AND o.evidence->>'action' = 'place_hold'
		       AND NOT (o.result ? 'reason') AND (SELECT count(*) FROM identity_operations) = 4
		FROM privacy_installation i, privacy_states ps, identity_operations o
		WHERE ps.person_id = $1 AND o.id = $3`, id, policy, held.OperationID).Scan(&valid); err != nil || !valid {
		t.Fatalf("ledger, privacy state or audit mismatch: %v", err)
	}
	if _, err := f.s.APIPersonByID(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("profile after release: %v", err)
	}
}

func TestPrivacyRetentionConcurrentChanges(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "remove"}, PersonID: id, Reason: "case",
	}); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	until := time.Now().Add(time.Hour)
	for range 2 {
		go func() {
			_, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: uuid.NewString()},
				RetentionChange{ExpectedVersion: 1, Reason: "case", HoldUntil: &until})
			results <- err
		}()
	}
	a, b := <-results, <-results
	if b == nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, ErrIdentityConflict) {
		t.Fatalf("want one successful edit and one conflict, got %v, %v", a, b)
	}
	if _, err := f.s.db.Exec(ctx, `UPDATE privacy_states SET deletion_state = 'deleted' WHERE person_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	_, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: "late"},
		RetentionChange{ExpectedVersion: 2, Reason: "case", HoldUntil: &until})
	if !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("change after deletion: %v", err)
	}
}
