// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRedactPrivacyCopies(t *testing.T) {
	ctx := t.Context()
	f := newProjectFixture(t)
	s, id := f.store, f.alex.person.ID
	create := func(person uuid.UUID, key string) uuid.UUID {
		t.Helper()
		receipt, _, err := s.CreatePrivacyExport(ctx, IdentityOperationInput{PersonID: person, IdempotencyKey: key},
			ExportRequest{Purpose: "case", Recipient: "team", Format: "json", From: time.Now().Add(-time.Hour), To: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		return receipt.ExportID
	}
	old := create(id, "old")
	other := create(f.sam.person.ID, "other")
	read := IdentityOperationInput{PersonID: id, IdempotencyKey: "read"}
	if _, _, err := s.DownloadPrivacyExport(ctx, read, old); err != nil {
		t.Fatal(err)
	}
	op := IdentityOperationInput{PersonID: id, Actor: "api", RequestID: "request-42", IdempotencyKey: "clear"}
	for _, reason := range []string{"  ", strings.Repeat("x", 501), "bad\x00case"} {
		if _, _, err := s.RedactPrivacyCopies(ctx, op, reason); !errors.Is(err, ErrInvalidRedaction) {
			t.Fatalf("invalid reason: %v", err)
		}
	}
	result, replay, err := s.RedactPrivacyCopies(ctx, op, " case-42 ")
	if err != nil || replay || result.RevokedExports != 1 || result.OperationID == uuid.Nil {
		t.Fatalf("redaction: %+v, %t, %v", result, replay, err)
	}
	if _, _, err := s.DownloadPrivacyExport(ctx, read, old); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revoked download replay: %v", err)
	}
	profile, err := s.APIPersonByID(ctx, id)
	if err != nil || profile.DisplayName != nil {
		t.Fatalf("profile: %+v, %v", profile, err)
	}
	people, _, err := s.ListAPIPersons(ctx, "Alex Rivera", uuid.Nil, 10)
	if err != nil || len(people) != 0 {
		t.Fatalf("old name search: %v, %v", people, err)
	}
	contributors, _, err := s.ProjectContributors(ctx, "github.com", "acme/tools", nil, 10)
	if err != nil || len(contributors) != 2 || contributors[0].DisplayName == nil ||
		contributors[1].ID != id || contributors[1].DisplayName != nil {
		t.Fatalf("shared project: %+v, %v", contributors, err)
	}
	fresh := create(id, "fresh")
	if got, replay, err := s.RedactPrivacyCopies(ctx, op, "case-42"); err != nil || !replay || got != result {
		t.Fatalf("redaction replay: %+v, %t, %v", got, replay, err)
	}
	if _, _, err := s.RedactPrivacyCopies(ctx, op, "case-43"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("key conflict: %v", err)
	}
	for person, artifact := range map[uuid.UUID]uuid.UUID{id: fresh, f.sam.person.ID: other} {
		_, _, err := s.DownloadPrivacyExport(ctx, IdentityOperationInput{PersonID: person, IdempotencyKey: "check"}, artifact)
		if err != nil {
			t.Errorf("unaffected download: %v", err)
		}
	}
	var valid bool
	if err := s.db.QueryRow(ctx, `
		SELECT r.revision = 1 AND r.kind = 'redact' AND o.actor = 'api' AND o.request_id = 'request-42'
		    AND o.evidence->>'reason' = 'case-42' AND NOT (o.result ? 'reason')
		    AND NOT EXISTS (SELECT 1 FROM privacy_held_names)
		FROM privacy_revisions r JOIN identity_operations o ON o.id = r.operation_id
		WHERE o.id = $1`, result.OperationID).Scan(&valid); err != nil || !valid {
		t.Fatalf("audit and recovery metadata: %t, %v", valid, err)
	}
}

func TestRedactionPreservesHeldNameAndRawEvidence(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	if _, err := f.s.db.Exec(ctx, `UPDATE persons SET display_name = 'Held Name' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(time.Hour)
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		PersonID: id, Operation: IdentityOperationInput{IdempotencyKey: "hold"}, LegalHoldUntil: &until, Reason: "case",
	}); err != nil {
		t.Fatal(err)
	}
	result, _, err := f.s.RedactPrivacyCopies(ctx, IdentityOperationInput{PersonID: id, IdempotencyKey: "clear"}, "case")
	if err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := f.s.db.QueryRow(ctx, `
		SELECT p.display_name IS NULL AND h.display_name = 'Held Name' AND r.revision = 2
		    AND e.payload = '{}'::jsonb AND ps.legal_hold_until > now()
		FROM privacy_redactions r JOIN privacy_held_names h USING (operation_id)
		JOIN persons p ON p.id = r.person_id JOIN privacy_states ps ON ps.person_id = p.id
		JOIN raw_events e ON e.id = $2 WHERE r.operation_id = $1`, result.OperationID, f.rawEventID).Scan(&valid); err != nil || !valid {
		t.Fatalf("held name or raw evidence: %t, %v", valid, err)
	}
	if schedule, err := f.s.PrivacyRetention(ctx, id); err != nil || schedule.Version != 1 {
		t.Fatalf("schedule after redaction: %+v, %v", schedule, err)
	}
}
