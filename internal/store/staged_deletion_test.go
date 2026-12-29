// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Dispatch only in disposable tests. ExecuteIdentityOperation holds the
// identity and person locks. Each stage rechecks the version, hold and clock.
// A completion receipt survives later hold changes; never filter by version.
func advanceDeletionTx(ctx context.Context, tx pgx.Tx, op *IdentityOperation, version int64, limit int) (string, error) {
	var derived, raw bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM privacy_derived_batches WHERE person_id = $1 AND complete),
		       EXISTS (SELECT 1 FROM privacy_raw_batches WHERE person_id = $1 AND complete)`,
		op.PersonID).Scan(&derived, &raw)
	if err != nil {
		return "", fmt.Errorf("read deletion progress: %w", err)
	}
	switch {
	case raw && !derived:
		return "review_required", nil
	case !derived:
		return cleanupDerivedTx(ctx, tx, op, version, limit)
	case !raw:
		return eraseRawTx(ctx, tx, op, version, limit)
	default:
		return retainAuditTx(ctx, tx, op, version, limit)
	}
}

func checkDeletionBatch(t *testing.T, f identityNormalizationFixture, key string, version int64, limit int, want string, replay bool) {
	t.Helper()
	got, repeated, err := runCleanupDrill(t, f, key, version, limit, "staged", advanceDeletionTx)
	if err != nil || got != want || repeated != replay {
		t.Fatalf("%s = %s, replay=%t, err=%v; want %s, %t", key, got, repeated, err, want, replay)
	}
}

func TestStagedDeletionDrill(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, false, 366)
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "redact"}
	if _, _, err := f.s.RedactPrivacyCopies(ctx, op, "case"); err != nil {
		t.Fatal(err)
	}
	checkDeletionBatch(t, f, "page", 1, 1, "more", false)
	checkDeletionBatch(t, f, "derived", 1, 100, "derived_complete", false)
	checkDeletionBatch(t, f, "derived", 1, 100, "derived_complete", true)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE NOT EXISTS (SELECT 1 FROM privacy_raw_batches)
		AND NOT EXISTS (SELECT 1 FROM jobs) AND NOT EXISTS (SELECT 1 FROM normalized_events)`) != 1 {
		t.Fatal("derived completion or replay crossed the raw boundary")
	}

	until := time.Now().Add(time.Hour)
	op.IdempotencyKey = "pause"
	if _, _, err := f.s.ChangePrivacyRetention(ctx, op, RetentionChange{
		ExpectedVersion: 1, Reason: "case", HoldUntil: &until,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runCleanupDrill(t, f, "stale", 1, 100, "staged", advanceDeletionTx); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("stale policy: %v", err)
	}
	checkDeletionBatch(t, f, "held", 2, 100, "held", false)
	release := true
	op.IdempotencyKey = "resume"
	if _, _, err := f.s.ChangePrivacyRetention(ctx, op, RetentionChange{
		ExpectedVersion: 2, Reason: "case", ReleaseHold: &release,
	}); err != nil {
		t.Fatal(err)
	}
	checkDeletionBatch(t, f, "held", 2, 100, "held", true)
	checkDeletionBatch(t, f, "event", 3, 100, "more", false)
	checkDeletionBatch(t, f, "event", 3, 100, "more", true)
	if countRows(t, f.s, `SELECT count(*) FROM identity_keys WHERE NOT EXISTS (SELECT 1 FROM raw_events)`) != 1 {
		t.Fatal("event batch did not preserve the identity for the next request")
	}
	checkDeletionBatch(t, f, "identity", 3, 100, "more", false)
	checkDeletionBatch(t, f, "raw", 3, 100, "raw_complete", false)
	checkDeletionBatch(t, f, "raw", 3, 100, "raw_complete", true)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_audit_batches`) != 0 {
		t.Fatal("raw completion or replay advanced audit retention")
	}
	checkDeletionBatch(t, f, "audit-page", 3, 1, "more", false)
	checkDeletionBatch(t, f, "finish", 3, 100, "audit_expired", false)
	checkDeletionBatch(t, f, "finish", 3, 100, "audit_expired", true)
	checkDeletionBatch(t, f, "page", 1, 1, "more", true)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_audit_batches WHERE stage = 'expire'
		AND NOT EXISTS (SELECT 1 FROM identity_operations WHERE created_at IS NOT NULL)`) != 2 {
		t.Fatal("audit expiration incomplete or replay added a batch")
	}
	restoreCleanup(t, f, "audit")
}

func TestStagedDeletionOutOfOrder(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, false, 366)
	// Simulate a raw completion receipt without its derived prerequisite.
	if _, err := f.s.db.Exec(t.Context(), `
		INSERT INTO privacy_raw_batches (revision, installation_id, person_id, policy_version, operation_id, complete)
		SELECT revision + 1, installation_id, $1, 1, gen_random_uuid(), true FROM privacy_installation`, f.person.ID); err != nil {
		t.Fatal(err)
	}
	checkDeletionBatch(t, f, "inconsistent", 1, 100, "review_required", false)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE NOT EXISTS (SELECT 1 FROM privacy_derived_batches)
		AND NOT EXISTS (SELECT 1 FROM privacy_audit_batches)`) != 1 {
		t.Fatal("advanced deletion despite inconsistent receipts")
	}
}

func TestStagedDeletionDeadlines(t *testing.T) {
	for _, days := range []int{29, 89, 364} {
		t.Run(fmt.Sprint(days), func(t *testing.T) {
			f := newIdentityNormalizationFixture(t)
			seedCleanupDrill(t, f, false, days)
			if days < 30 {
				checkDeletionBatch(t, f, "derived", 1, 100, "early", false)
				if countRows(t, f.s, `SELECT count(*) FROM privacy_derived_batches`) != 0 {
					t.Fatal("premature derived cleanup")
				}
				return
			}
			checkDeletionBatch(t, f, "derived", 1, 100, "derived_complete", false)
			if days < 90 {
				checkDeletionBatch(t, f, "raw", 1, 100, "early", false)
				if countRows(t, f.s, `SELECT count(*) FROM privacy_raw_batches`) != 0 {
					t.Fatal("premature raw cleanup")
				}
				return
			}
			checkDeletionBatch(t, f, "event", 1, 100, "more", false)
			checkDeletionBatch(t, f, "identity", 1, 100, "more", false)
			checkDeletionBatch(t, f, "raw", 1, 100, "raw_complete", false)
			checkDeletionBatch(t, f, "audit", 1, 100, "audit_minimized", false)
			if countRows(t, f.s, `SELECT count(*) FROM identity_operations WHERE created_at IS NULL OR evidence IS NOT NULL`) != 0 {
				t.Fatal("audit evidence was retained or accountability expired early")
			}
		})
	}
}
