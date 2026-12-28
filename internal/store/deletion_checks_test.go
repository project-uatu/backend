// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestDeletionCheckVersionAndReplay(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	op := IdentityOperationInput{PersonID: id, IdempotencyKey: "check", Actor: "api", RequestID: "req-42"}
	req := DeletionCheckRequest{ExpectedVersion: 1, Reason: "case-42"}
	for _, invalid := range []DeletionCheckRequest{
		{Reason: "case"}, {ExpectedVersion: 1, Reason: "  "}, {ExpectedVersion: 1, Reason: strings.Repeat("x", 501)},
	} {
		if _, _, err := f.s.CheckPrivacyDeletion(ctx, op, invalid); !errors.Is(err, ErrInvalidRetention) {
			t.Fatalf("invalid check: %v", err)
		}
	}
	if _, _, err := f.s.CheckPrivacyDeletion(ctx, op, req); !errors.Is(err, ErrNotFound) {
		t.Fatalf("before takedown: %v", err)
	}
	td, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		PersonID: id, Reason: "case", Operation: IdentityOperationInput{IdempotencyKey: "remove"},
	})
	if err != nil {
		t.Fatal(err)
	}
	first, replay, err := f.s.CheckPrivacyDeletion(ctx, op, req)
	if err != nil || replay || first.Outcome != "early" || first.Version != 1 || first.NextCheckAt == nil ||
		!first.NextCheckAt.Equal(td.TakedownAt.AddDate(0, 0, 30)) {
		t.Fatalf("early check: %+v, replay=%t, %v", first, replay, err)
	}
	until := td.TakedownAt.AddDate(0, 0, 40)
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: "hold"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", HoldUntil: &until}); err != nil {
		t.Fatal(err)
	}
	got, replay, err := f.s.CheckPrivacyDeletion(ctx, op, req)
	if err != nil || !replay || got.OperationID != first.OperationID || got.Outcome != "early" || !got.CheckedAt.Equal(first.CheckedAt) {
		t.Fatalf("replay: %+v, replay=%t, %v", got, replay, err)
	}
	changed := req
	changed.ExpectedVersion = 2
	if _, _, err := f.s.CheckPrivacyDeletion(ctx, op, changed); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed version under original key: %v", err)
	}
	op.IdempotencyKey = "second"
	if _, _, err := f.s.CheckPrivacyDeletion(ctx, op, req); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("stale version: %v", err)
	}
	held, _, err := f.s.CheckPrivacyDeletion(ctx, op, changed)
	if err != nil || held.Outcome != "held" || held.NextCheckAt == nil || !held.NextCheckAt.Equal(until) {
		t.Fatalf("held: %+v, %v", held, err)
	}
	var valid bool
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) = 2 AND bool_and(actor = 'api' AND request_id = 'req-42'
		    AND evidence->>'reason' = 'case-42' AND NOT (result ? 'reason'))
		    AND (SELECT revision FROM privacy_installation) = 2
		FROM identity_operations WHERE kind = 'deletion_check'`).Scan(&valid); err != nil || !valid {
		t.Fatalf("audit mismatch: %v", err)
	}
}

func TestDeletionCheckOverdue(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	// Seed an old takedown through the real ledger trigger. All three
	// deadlines have passed, but a legal hold still takes precedence.
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
		VALUES ($1, 'takedown', $2, 'old', repeat('a', 64), 'operator', 1000)`, uuid.New(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO privacy_states (person_id, takedown_at, retention_policy, deletion_state, legal_hold_until)
		VALUES ($1, now() - interval '400 days', $2, 'takedown_pending', now() + interval '1 day')`,
		id, defaultPrivacyRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	check := func(key string, version int64, want string) {
		t.Helper()
		got, _, err := f.s.CheckPrivacyDeletion(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: key},
			DeletionCheckRequest{ExpectedVersion: version, Reason: "case"})
		if err != nil || got.Outcome != want || (got.NextCheckAt != nil) != (want == "held") {
			t.Fatalf("%s: %+v, %v", key, got, err)
		}
	}
	check("held", 1, "held")
	release := true
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: "release"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", ReleaseHold: &release}); err != nil {
		t.Fatal(err)
	}
	check("due", 2, "due")
	var intact bool
	if err := f.s.db.QueryRow(ctx, `
		SELECT ps.deletion_state = 'takedown_pending'
		    AND EXISTS (SELECT 1 FROM raw_events WHERE id = $2)
		    AND EXISTS (SELECT 1 FROM event_people WHERE person_id = $1)
		    AND EXISTS (SELECT 1 FROM identity_assignments WHERE person_id = $1)
		FROM privacy_states ps WHERE ps.person_id = $1`, id, f.rawEventID).Scan(&intact); err != nil || !intact {
		t.Fatalf("overdue check changed data: %v", err)
	}
	if _, err := f.s.db.Exec(ctx, `UPDATE privacy_states SET retention_policy = '{}' WHERE person_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	check("mismatch", 2, "review_required")
}

func TestDeletionCheckExpiredHold(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	// A historical hold that ended before the derived deadline must not
	// override that deadline.
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
		VALUES ($1, 'takedown', $2, 'old', repeat('a', 64), 'operator', 1000)`, uuid.New(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO privacy_states (person_id, takedown_at, retention_policy, deletion_state, legal_hold_until)
		VALUES ($1, now() - interval '2 days', $2, 'takedown_pending', now() - interval '1 day')`,
		id, defaultPrivacyRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	got, _, err := f.s.CheckPrivacyDeletion(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: "check"},
		DeletionCheckRequest{ExpectedVersion: 1, Reason: "case"})
	if err != nil || got.Outcome != "early" || got.NextCheckAt == nil || !got.NextCheckAt.After(time.Now()) {
		t.Fatalf("expired hold: %+v, %v", got, err)
	}
}
