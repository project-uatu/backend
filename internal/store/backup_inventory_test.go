// SPDX-License-Identifier: Apache-2.0

package store

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestBackupInventory(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	db := f.s.db
	root, copyID, archive := uuid.New(), uuid.New(), uuid.New()
	register := func(id, chain uuid.UUID, age int, revision int64) error {
		t.Helper()
		_, err := db.Exec(ctx, `
			INSERT INTO privacy_backups (backup_id, chain_id, installation_id, revision, captured_at, sha256)
			SELECT $1, $2, installation_id, $3, now() - $4::integer * interval '24 hours', repeat('a',64)
			FROM privacy_installation`, id, chain, revision, age)
		return err
	}
	for i, id := range []uuid.UUID{root, copyID, archive} {
		if err := register(id, root, 10-i, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := register(uuid.New(), copyID, 1, 0); err == nil {
		t.Fatal("accepted a nested chain")
	}
	check := func(id uuid.UUID, want string, destroyed bool, days int) {
		t.Helper()
		var status string
		var complete, lifetime bool
		err := db.QueryRow(ctx, `
			SELECT i.status, i.chain_destroyed, i.expires_at = root.captured_at + $2::integer * interval '24 hours'
			FROM privacy_backup_inventory i JOIN privacy_backups root ON root.backup_id = i.chain_id
			WHERE i.backup_id = $1`, id, days).Scan(&status, &complete, &lifetime)
		if err != nil || status != want || complete != destroyed || !lifetime {
			t.Fatalf("inventory: status=%s destroyed=%t lifetime=%t err=%v", status, complete, lifetime, err)
		}
	}
	check(copyID, "available", false, 35)
	hold := time.Now().AddDate(0, 0, 60)
	_, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		PersonID: f.person.ID, Reason: "case", LegalHoldUntil: &hold,
		Operation:       IdentityOperationInput{IdempotencyKey: "remove"},
		RetentionPolicy: &PrivacyRetentionPolicy{BackupDays: 9},
	})
	if err != nil {
		t.Fatal(err)
	}
	check(archive, "expired", false, 9)
	if err := register(uuid.New(), root, 1, 0); err == nil {
		t.Fatal("accepted stale revision")
	}
	policy := defaultPrivacyRetentionPolicy()
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "relax"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	check(root, "expired", false, 9)
	fresh := uuid.New()
	if err := register(fresh, fresh, 0, 2); err != nil {
		t.Fatal(err)
	}
	check(fresh, "available", false, 35)
	for i, id := range []uuid.UUID{copyID, archive, root} {
		if _, err := db.Exec(ctx, `INSERT INTO privacy_backup_destructions (backup_id, receipt) VALUES ($1, $2)`, id, uuid.New()); err != nil {
			t.Fatal(err)
		}
		check(id, "destroyed", i == 2, 9)
	}
	check(copyID, "destroyed", true, 9)
	if _, err := db.Exec(ctx, `DELETE FROM privacy_backup_destructions`); err == nil {
		t.Fatal("removed destruction receipts")
	}
	if _, err := db.Exec(ctx, `UPDATE privacy_backups SET captured_at = now()`); err == nil {
		t.Fatal("rewrote backup age")
	}
}
