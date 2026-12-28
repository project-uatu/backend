// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func seedSharedCommit(t *testing.T, extra *assignedPerson) (identityNormalizationFixture, Person) {
	t.Helper()
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	other, err := f.s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := f.s.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: IdentityKey{Kind: "email", Value: "other@example.org", Normalized: "other@example.org"},
		PersonID:    other.ID, Method: "test", Disposition: "accepted",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.db.Exec(ctx, `
		UPDATE raw_events SET source_key = 'github_commits', kind = 'commit',
		    payload = '{"sha":"original","repository":"octocat/private","url":"https://example.org/octocat"}',
		    actor_keys = actor_keys || '[{"key":{"identity_key":{"kind":"email","value":"other@example.org"}},"role":"co_author"}]';
		INSERT INTO raw_event_actor_keys SELECT id,'email',$3,'other@example.org' FROM raw_events;
		UPDATE normalized_events SET kind = 'commit_authored', action_key = 'authored', title = 'octocat',
		    project = 'octocat/private', url = 'https://example.org/octocat';
		INSERT INTO event_people (normalized_event_id,person_id,role,occurred_at,identity_claim_id)
		SELECT id,$1,'co_author',occurred_at,$2 FROM normalized_events`,
		pgx.QueryExecModeSimpleProtocol, other.ID, claim.ID, uuid.Nil); err != nil {
		t.Fatal(err)
	}
	if extra != nil {
		*extra = newAssignedPerson(t, f.s, f.forge, "Third", "third")
		if _, err := f.s.db.Exec(ctx, `
			UPDATE raw_events SET actor_keys = actor_keys || jsonb_build_array(
			    jsonb_set(jsonb_set(actor_keys->0,'{key,identity_key,value}','"third"'),'{role}','"co_author"'));
			INSERT INTO raw_event_actor_keys SELECT id,'login',forge_instance_id,'third' FROM raw_events;
			INSERT INTO event_people (normalized_event_id,person_id,role,occurred_at,identity_claim_id)
			SELECT id,$1,'co_author',occurred_at,$2 FROM normalized_events`,
			pgx.QueryExecModeSimpleProtocol, extra.person.ID, extra.claimID); err != nil {
			t.Fatal(err)
		}
	}
	seedCleanupDrill(t, f, false, 91)
	finishDerived(t, f, 1)
	return f, other
}

func TestSharedCommitDrill(t *testing.T) {
	f, other := seedSharedCommit(t, nil)
	ctx := t.Context()
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_raw_removals ADD CONSTRAINT drill_failure CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runCleanupDrill(t, f, "replace", 1, 1, "raw", eraseRawTx); err == nil {
		t.Fatal("expected removal receipt failure")
	}
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE id = $1 AND (SELECT count(*) FROM raw_events) = 1
	    AND NOT EXISTS (SELECT 1 FROM privacy_commit_versions)`, f.rawEventID) != 1 {
		t.Fatal("replacement escaped rollback")
	}
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_raw_removals DROP CONSTRAINT drill_failure`); err != nil {
		t.Fatal(err)
	}
	checkRaw(t, f, "replace", 1, "more", false)
	checkRaw(t, f, "replace", 1, "more", true)
	checkRaw(t, f, "keys", 1, "more", false)
	checkRaw(t, f, "done", 1, "raw_complete", false)
	var raw, action uuid.UUID
	if err := f.s.db.QueryRow(ctx, `
		SELECT r.id,n.id FROM privacy_commit_versions v JOIN raw_events r ON r.id = v.raw_event_id
		JOIN normalized_events n ON n.raw_event_id = r.id
		WHERE v.person_id = $1 AND v.original_id = $2 AND r.id <> $2
		  AND r.kind = 'minimal_commit' AND r.payload = '{}' AND r.actor_keys = '[]'
		  AND r.external_id = 'minimal:' || r.id::text AND n.is_current
		  AND NOT EXISTS (SELECT 1 FROM raw_event_actor_keys)
		  AND (SELECT count(*) FROM raw_events) = 1`, other.ID, f.rawEventID).Scan(&raw, &action); err != nil {
		t.Fatal(err)
	}
	if _, done, err := f.s.QueueRenormalization(ctx, 3, uuid.Nil, 100); err != nil || !done {
		t.Fatalf("queue: %t, %v", done, err)
	}
	if err := f.s.ReplaceNormalizedActions(ctx, raw, 3, []NormalizedActionInput{{
		ActionKey: "authored", Kind: "commit_authored", Title: "resurrected", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.ReplaceEventPeople(ctx, action, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("changed minimal links: %v", err)
	}
	if _, err := f.s.SaveRawEvent(ctx, RawEventInput{ForgeInstanceID: f.forge.ID, ExternalID: "minimal:" + raw.String(),
		Kind: "commit", Payload: []byte(`{"title":"resurrected"}`), PayloadSchemaVersion: 1}); err == nil {
		t.Fatal("overwrote minimal version")
	}
	if countRows(t, f.s, `SELECT count(*) FROM normalization_jobs`) != 0 {
		t.Fatal("queued minimal version")
	}
	if _, err := f.s.SaveRawEvent(ctx, RawEventInput{ForgeInstanceID: f.forge.ID, ExternalID: "identity-generation-event",
		Kind: "commit", Payload: []byte(`{}`), PayloadSchemaVersion: 1}); err == nil {
		t.Fatal("restored original commit")
	}
	filter := ActivityFilter{PersonID: other.ID, From: f.occurredAt.Add(-time.Hour), To: f.occurredAt.Add(time.Hour),
		Source: SourceGitHubCommits, Limit: 10}
	page, err := f.s.ActivityPage(ctx, filter)
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("remaining activity: %+v, %v", page, err)
	}
	entry := page.Entries[0]
	if entry.Role != "co_author" || entry.Kind != "commit_authored" || !entry.OccurredAt.Equal(f.occurredAt) ||
		entry.Title != "" || entry.URL != "" || entry.Project != "" {
		t.Fatalf("unexpected minimal entry: %+v", entry)
	}
	filter.PersonID = f.person.ID
	if page, err := f.s.ActivityPage(ctx, filter); err != nil || len(page.Entries) != 0 {
		t.Fatalf("deleted activity: %+v, %v", page, err)
	}
	restoreCleanup(t, f, "shared")
	second := f
	second.person = other
	seedCleanupDrill(t, second, false, 91)
	finishDerived(t, second, 1)
	checkRaw(t, second, "remove-version", 1, "more", false)
	checkRaw(t, second, "remove-key", 1, "more", false)
	checkRaw(t, second, "finished", 1, "raw_complete", false)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events`) != 0 {
		t.Fatal("minimal version survived its owner's erasure")
	}
	restoreCleanup(t, f, "raw")
}

func TestSharedCommitIndependentVersions(t *testing.T) {
	var third assignedPerson
	f, other := seedSharedCommit(t, &third)
	checkRaw(t, f, "replace", 1, "more", false)
	if countRows(t, f.s, `SELECT count(DISTINCT raw_event_id) FROM privacy_commit_versions WHERE original_id = $1`, f.rawEventID) != 2 {
		t.Fatal("expected separate replacements")
	}
	if _, _, err := f.s.ExecutePrivacyTakedown(t.Context(), PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "later"}, PersonID: other.ID, Reason: "case",
	}); err != nil {
		t.Fatal(err)
	}
	if countRows(t, f.s, `SELECT count(*) FROM normalized_events n JOIN event_people ep ON ep.normalized_event_id = n.id
	    WHERE n.is_current AND ep.person_id = $1 AND (SELECT count(*) FROM normalized_events WHERE is_current) = 1`,
		third.person.ID) != 1 {
		t.Fatal("takedown affected an unrelated contributor")
	}
}

func TestSharedCommitHeld(t *testing.T) {
	f, other := seedSharedCommit(t, nil)
	until := time.Now().Add(time.Hour)
	if _, _, err := f.s.ExecutePrivacyTakedown(t.Context(), PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "hold"}, PersonID: other.ID, LegalHoldUntil: &until, Reason: "case",
	}); err != nil {
		t.Fatal(err)
	}
	checkRaw(t, f, "held", 1, "review_required", false)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE payload->>'sha' = 'original'
	    AND NOT EXISTS (SELECT 1 FROM privacy_commit_versions) AND NOT EXISTS (SELECT 1 FROM privacy_raw_batches)`) != 1 {
		t.Fatal("held evidence changed")
	}
}

func TestSharedCommitReview(t *testing.T) {
	f, other := seedSharedCommit(t, nil)
	if _, err := f.s.db.Exec(t.Context(), `UPDATE event_people SET role = 'author' WHERE person_id = $1`, other.ID); err != nil {
		t.Fatal(err)
	}
	checkRaw(t, f, "uncertain", 1, "review_required", false)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE payload->>'sha' = 'original'
	    AND NOT EXISTS (SELECT 1 FROM privacy_commit_versions)`) != 1 {
		t.Fatal("ambiguous evidence changed")
	}
}
