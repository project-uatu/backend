// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func checkAudit(t *testing.T, f identityNormalizationFixture, key string, version int64, limit int, want string, replay bool) {
	t.Helper()
	got, repeated, err := runCleanupDrill(t, f, key, version, limit, "audit", retainAuditTx)
	if err != nil || got != want || repeated != replay {
		t.Fatalf("%s = %s, replay=%t, err=%v; want %s, %t", key, got, repeated, err, want, replay)
	}
}

func TestAuditRetentionDrill(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, true, 366)
	if _, err := f.s.db.Exec(ctx, `UPDATE persons SET display_name = 'Held Name' WHERE id = $1`, f.person.ID); err != nil {
		t.Fatal(err)
	}
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "private-key", Actor: "private-actor", RequestID: "private-request"}
	receipt, _, err := f.s.RedactPrivacyCopies(ctx, op, "private-reason")
	if err != nil {
		t.Fatal(err)
	}
	checkReplay := func() {
		t.Helper()
		got, replay, err := f.s.RedactPrivacyCopies(ctx, op, "private-reason")
		if err != nil || !replay || got != receipt {
			t.Fatalf("redaction replay: %+v, %t, %v", got, replay, err)
		}
		if _, _, err := f.s.RedactPrivacyCopies(ctx, op, "different"); !errors.Is(err, ErrIdempotencyConflict) {
			t.Fatalf("reused key: %v", err)
		}
	}
	checkAudit(t, f, "held", 1, 100, "held", false)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_held_names h JOIN identity_operations o ON o.id = h.operation_id
	    WHERE h.display_name = 'Held Name' AND o.evidence->>'reason' = 'private-reason'`) != 1 {
		t.Fatal("held evidence lost")
	}
	release := true
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "release"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", ReleaseHold: &release}); err != nil {
		t.Fatal(err)
	}
	finishDerived(t, f, 2)
	if _, _, err := runCleanupDrill(t, f, "stale", 1, 1, "audit", retainAuditTx); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("stale version: %v", err)
	}
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_audit_dispositions ADD CONSTRAINT drill_failure CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runCleanupDrill(t, f, "first", 2, 100, "audit", retainAuditTx); err == nil {
		t.Fatal("expected failed disposition")
	}
	if countRows(t, f.s, `SELECT count(*) FROM privacy_held_names WHERE NOT EXISTS (SELECT 1 FROM privacy_audit_batches)
	    AND NOT EXISTS (SELECT 1 FROM identity_operations WHERE key_fingerprint IS NOT NULL)`) != 1 {
		t.Fatal("partial audit cleanup escaped rollback")
	}
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_audit_dispositions DROP CONSTRAINT drill_failure`); err != nil {
		t.Fatal(err)
	}
	checkAudit(t, f, "first", 2, 1, "more", false)
	checkAudit(t, f, "first", 2, 1, "more", true)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_audit_dispositions`) != 2 {
		t.Fatal("expected one prior audit plus the current attempt")
	}
	// Even past audit_due, missing raw completion permits only minimization.
	checkAudit(t, f, "minimize", 2, 100, "audit_minimized", false)
	if countRows(t, f.s, `SELECT count(*) FROM identity_operations o WHERE id = $1
	    AND evidence IS NULL AND idempotency_key IS NULL AND actor <> 'private-actor'
	    AND request_id <> 'private-request' AND created_at IS NOT NULL
	    AND NOT EXISTS (SELECT 1 FROM privacy_held_names)`, receipt.OperationID) != 1 {
		t.Fatal("minimization lost accountability or retained private data")
	}
	checkReplay()
	checkRaw(t, f, "original", 2, "more", false)
	checkRaw(t, f, "identity", 2, "more", false)
	checkRaw(t, f, "raw-done", 2, "raw_complete", false)
	checkAudit(t, f, "expire-first", 2, 1, "more", false)
	until := time.Now().Add(time.Hour)
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "pause"},
		RetentionChange{ExpectedVersion: 2, Reason: "case", HoldUntil: &until}); err != nil {
		t.Fatal(err)
	}
	checkAudit(t, f, "pause-check", 3, 100, "held", false)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_audit_dispositions WHERE stage = 'expire'`) != 2 {
		t.Fatal("expiration continued under hold")
	}
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "resume"},
		RetentionChange{ExpectedVersion: 3, Reason: "case", ReleaseHold: &release}); err != nil {
		t.Fatal(err)
	}
	checkAudit(t, f, "finish", 4, 100, "audit_expired", false)
	checkAudit(t, f, "finish", 4, 100, "audit_expired", true)
	checkAudit(t, f, "first", 2, 1, "more", true)
	checkReplay()
	if countRows(t, f.s, `SELECT count(*) FROM identity_operations WHERE actor IS NOT NULL OR request_id IS NOT NULL
	    OR created_at IS NOT NULL OR evidence IS NOT NULL OR idempotency_key IS NOT NULL`) != 0 {
		t.Fatal("expired audit details remain")
	}
	restoreCleanup(t, f, "audit")
}

func TestAuditRetentionDeadlines(t *testing.T) {
	for _, test := range []struct {
		days int
		want string
	}{{89, "early"}, {91, "audit_minimized"}, {364, "audit_minimized"}, {366, "audit_expired"}} {
		t.Run(fmt.Sprint(test.days), func(t *testing.T) {
			f := newIdentityNormalizationFixture(t)
			seedCleanupDrill(t, f, false, test.days)
			finishDerived(t, f, 1)
			if test.days >= 90 {
				checkRaw(t, f, "original", 1, "more", false)
				checkRaw(t, f, "identity", 1, "more", false)
				checkRaw(t, f, "raw-done", 1, "raw_complete", false)
			}
			checkAudit(t, f, "audit", 1, 100, test.want, false)
		})
	}
}

func TestAuditRetentionShared(t *testing.T) {
	for _, direction := range []string{"source", "target"} {
		t.Run(direction, func(t *testing.T) { drillSharedAudit(t, direction) })
	}
}

func drillSharedAudit(t *testing.T, direction string) {
	t.Helper()
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	other := newAssignedPerson(t, f.s, f.forge, "Other", "other")
	source, target := f.person.ID, other.person.ID
	if direction == "target" {
		source, target = target, source
	}
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO identity_operations (id,kind,person_id,target_person_id,idempotency_key,request_hash,actor,normalizer_version)
		VALUES (gen_random_uuid(),'split',$1,$2,'other',repeat('a',64),'operator',1001),
		       (gen_random_uuid(),'claim',$3,NULL,'earlier',repeat('b',64),'operator',1002)`, source, target, f.person.ID); err != nil {
		t.Fatal(err)
	}
	hold := time.Now().Add(time.Hour)
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "hold"}, PersonID: other.person.ID,
		LegalHoldUntil: &hold, Reason: "held case",
	}); err != nil {
		t.Fatal(err)
	}
	seedCleanupDrill(t, f, false, 366)
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "private"}
	receipt, _, err := f.s.RedactPrivacyCopies(ctx, op, "private evidence")
	if err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		t.Helper()
		var records string
		if err := f.s.db.QueryRow(ctx, `SELECT jsonb_agg(o ORDER BY id)::text FROM identity_operations o
			WHERE person_id = $1 OR kind IN ('split','claim')`, other.person.ID).Scan(&records); err != nil {
			t.Fatal(err)
		}
		return records
	}
	before := snapshot()
	finishDerived(t, f, 1)
	checkAudit(t, f, "page", 1, 1, "more", false)
	checkAudit(t, f, "shared", 1, 100, "review_required", false)
	checkAudit(t, f, "shared", 1, 100, "review_required", true)
	if snapshot() != before || countRows(t, f.s, `SELECT count(*) FROM identity_operations
	    WHERE id = $1 AND evidence IS NULL AND created_at IS NOT NULL`, receipt.OperationID) != 1 {
		t.Fatal("minimization crossed the shared boundary or left independent evidence")
	}
	checkRaw(t, f, "original", 1, "more", false)
	checkRaw(t, f, "identity", 1, "more", false)
	checkRaw(t, f, "raw-done", 1, "raw_complete", false)
	checkAudit(t, f, "expire", 1, 100, "review_required", false)
	checkAudit(t, f, "expire", 1, 100, "review_required", true)
	if snapshot() != before || countRows(t, f.s, `SELECT count(*) FROM identity_operations
	    WHERE person_id = $1 AND kind NOT IN ('claim','split') AND created_at IS NOT NULL`, f.person.ID) != 0 {
		t.Fatal("expiration changed protected records or skipped independent operations")
	}
	if got, replay, err := f.s.RedactPrivacyCopies(ctx, op, "private evidence"); err != nil || !replay || got != receipt {
		t.Fatalf("redaction replay: %+v, %t, %v", got, replay, err)
	}
	restoreCleanup(t, f, "mixed")
}

func TestAuditRetentionCustomPolicy(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, false, 45)
	policy := defaultPrivacyRetentionPolicy()
	policy.RawDays, policy.AuditDays = 35, 40
	if _, _, err := f.s.ChangePrivacyRetention(t.Context(), IdentityOperationInput{
		PersonID: f.person.ID, IdempotencyKey: "custom",
	}, RetentionChange{ExpectedVersion: 1, Reason: "case", Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	finishDerived(t, f, 2)
	checkRaw(t, f, "original", 2, "more", false)
	checkRaw(t, f, "identity", 2, "more", false)
	checkRaw(t, f, "raw-done", 2, "raw_complete", false)
	checkAudit(t, f, "audit", 2, 100, "audit_expired", false)
	// An older replica may still try to insert using a plaintext key.
	if _, err := f.s.db.Exec(t.Context(), `
		INSERT INTO identity_operations (id,kind,person_id,idempotency_key,request_hash,actor,normalizer_version)
		VALUES (gen_random_uuid(),'retention',$1,'custom',repeat('a',64),'operator',1001)`, f.person.ID); err == nil {
		t.Fatal("reused expired key")
	}
}
