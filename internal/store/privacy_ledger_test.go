// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestPrivacyLedgerTakedown(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	previous := uuid.New()
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO persons (id) VALUES ($1);
		INSERT INTO identity_claims (id, identity_key_id, person_id, method, disposition)
		VALUES (gen_random_uuid(), $2, $1, 'test', 'superseded')`,
		pgx.QueryExecModeSimpleProtocol, previous, f.claim.IdentityKeyID); err != nil {
		t.Fatal(err)
	}
	hold := time.Now().UTC().Add(48 * time.Hour).Truncate(time.Microsecond)
	input := PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "ledger"},
		PersonID:  f.person.ID, Reason: "case reference", LegalHoldUntil: &hold,
		RetentionPolicy: &PrivacyRetentionPolicy{RawDays: 120},
	}
	result, replay, err := f.s.ExecutePrivacyTakedown(ctx, input)
	if err != nil || replay {
		t.Fatalf("takedown: replay=%t, err=%v", replay, err)
	}
	if _, replay, err := f.s.ExecutePrivacyTakedown(ctx, input); err != nil || !replay {
		t.Fatalf("retry: replay=%t, err=%v", replay, err)
	}
	input.Reason = "changed"
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, input); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed request: %v", err)
	}
	var count int
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) FROM privacy_ledger_claims WHERE revision = 1 AND person_id = $1
		AND identity_key_id = $2`, previous, f.claim.IdentityKeyID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("historical owner references = %d, err=%v", count, err)
	}
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) FROM privacy_ledger l
		JOIN privacy_installation i USING (installation_id, revision)
		JOIN privacy_ledger_claims c USING (revision, person_id)
		JOIN privacy_ledger_events e USING (revision)
		WHERE revision = 1 AND policy_version = 1 AND operation_id = $1 AND person_id = $2
		  AND legal_hold_until = $3 AND takedown_at = $4 AND deletion_state = 'takedown_pending'
		  AND c.claim_id = $5 AND e.raw_event_id = $6
		  AND (derived_days, raw_days, audit_days, backup_days) = (30, 120, 365, 35)
		  AND derived_due - takedown_at = interval '720 hours'
		  AND raw_due - takedown_at = interval '2880 hours'
		  AND audit_due - takedown_at = interval '8760 hours'`,
		result.OperationID, f.person.ID, hold, result.TakedownAt, f.claim.ID, f.rawEventID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("matching ledger entries = %d, err=%v", count, err)
	}
	for _, statement := range []string{
		`UPDATE privacy_ledger SET policy_version = 2`,
		`DELETE FROM privacy_ledger_claims`,
		`TRUNCATE privacy_ledger_events`,
	} {
		if _, err := f.s.db.Exec(ctx, statement); err == nil {
			t.Errorf("unexpectedly allowed %s", statement)
		}
	}
}

func TestPrivacyLedgerRollback(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	// Fail after allocating the revision and writing the decision.
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_ledger_events ADD CONSTRAINT reject_event CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	input := PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "retry"},
		PersonID:  f.person.ID, Reason: "case reference",
	}
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, input); err == nil {
		t.Fatal("takedown succeeded without recording event references")
	}
	if _, err := f.s.APIPersonByID(ctx, f.person.ID); err != nil {
		t.Fatalf("profile after failed takedown: %v", err)
	}
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_ledger_events DROP CONSTRAINT reject_event`); err != nil {
		t.Fatal(err)
	}
	if _, replay, err := f.s.ExecutePrivacyTakedown(ctx, input); err != nil || replay {
		t.Fatalf("retry after rollback: replay=%t, err=%v", replay, err)
	}
	var revision int64
	if err := f.s.db.QueryRow(ctx, `SELECT revision FROM privacy_installation`).Scan(&revision); err != nil || revision != 1 {
		t.Fatalf("revision after retry = %d, err=%v", revision, err)
	}
}

func TestPrivacyLedgerConcurrentRevisions(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	const writers = 4
	results := make(chan error, writers)
	for range writers {
		person, err := s.CreatePerson(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			_, _, err := s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
				Operation: IdentityOperationInput{IdempotencyKey: "remove"},
				PersonID:  person.ID, Reason: "case reference",
			})
			results <- err
		}()
	}
	for range writers {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	var contiguous bool
	if err := s.db.QueryRow(ctx, `
		SELECT count(*) = $1 AND max(l.revision) = $1 AND max(i.revision) = $1
		FROM privacy_ledger l JOIN privacy_installation i USING (installation_id)`, writers).Scan(&contiguous); err != nil || !contiguous {
		t.Fatalf("contiguous revisions = %t, err=%v", contiguous, err)
	}
}

func TestPrivacyLedgerUpgrade(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, options.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations[:17] {
		if _, err := conn.Exec(ctx, m.sql, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("%s: %v", m.name, err)
		}
	}
	person := uuid.New()
	if _, err := conn.Exec(ctx, `
		SET TIME ZONE 'America/New_York';
		INSERT INTO persons (id) VALUES ($1);
		INSERT INTO privacy_states (person_id, takedown_at, retention_policy, deletion_state, legal_hold_until)
		VALUES ($1, '2026-03-07 12:00Z', '{"derived_days":1,"raw_days":2,"audit_days":3,"backup_days":4}',
		        'takedown_pending', '2026-05-01 00:00Z')`, pgx.QueryExecModeSimpleProtocol, person); err != nil {
		t.Fatal(err)
	}
	upgrade := migrations[17].sql
	if _, err := conn.Exec(ctx, upgrade, pgx.QueryExecModeSimpleProtocol); err == nil {
		t.Fatal("upgrade accepted a takedown without an audit operation")
	}
	if _, err := conn.Exec(ctx, `
		INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
		VALUES ($1, 'takedown', $2, 'original', repeat('a', 64), 'operator', 1000)`, uuid.New(), person); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, upgrade, pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
	var match bool
	if err := conn.QueryRow(ctx, `
		SELECT revision = 1 AND policy_version = 1 AND derived_due = '2026-03-08 12:00Z'
		    AND legal_hold_until = '2026-05-01 00:00Z' AND backup_days = 4
		FROM privacy_ledger WHERE person_id = $1`, person).Scan(&match); err != nil || !match {
		t.Fatalf("backfilled schedule matches = %t, err=%v", match, err)
	}
}
