// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func checkRaw(t *testing.T, f identityNormalizationFixture, key string, version int64, want string, replay bool) {
	t.Helper()
	got, repeated, err := runCleanupDrill(t, f, key, version, 1, "raw", eraseRawTx)
	if err != nil || got != want || repeated != replay {
		t.Fatalf("%s = %s, replay=%t, err=%v; want %s, %t", key, got, repeated, err, want, replay)
	}
}

func finishDerived(t *testing.T, f identityNormalizationFixture, version int64) {
	t.Helper()
	if got, _, err := runDerivedDrill(t, f, uuid.NewString(), version, 100); err != nil || got != "derived_complete" {
		t.Fatalf("derived cleanup: %s, %v", got, err)
	}
}

func TestRawErasureDrill(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	account := GitHubAccount{AccountID: "123", Login: "octocat", NodeID: "fixture", AccountCreatedAt: f.occurredAt}
	if _, err := f.s.TrackGitHubAccountForPerson(ctx, f.person.ID, f.forge.ID, account); err != nil {
		t.Fatal(err)
	}
	seedCleanupDrill(t, f, false, 91)
	checkRaw(t, f, "order", 1, "review_required", false)
	finishDerived(t, f, 1)
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_raw_removals ADD CONSTRAINT drill_failure CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runCleanupDrill(t, f, "first", 1, 1, "raw", eraseRawTx); err == nil {
		t.Fatal("expected receipt failure")
	}
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE NOT EXISTS (SELECT 1 FROM privacy_raw_batches)`) != 1 {
		t.Fatal("failed erasure committed")
	}
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_raw_removals DROP CONSTRAINT drill_failure`); err != nil {
		t.Fatal(err)
	}
	checkRaw(t, f, "first", 1, "more", false)
	checkRaw(t, f, "first", 1, "more", true)
	if countRows(t, f.s, `SELECT count(*) FROM identity_assignments WHERE NOT EXISTS (SELECT 1 FROM raw_events)`) != 2 {
		t.Fatal("first page removed identities or left payload")
	}
	checkRaw(t, f, "account", 1, "more", false)
	checkRaw(t, f, "keys", 1, "more", false)
	checkRaw(t, f, "keys2", 1, "more", false)
	checkRaw(t, f, "finish", 1, "raw_complete", false)
	checkRaw(t, f, "again", 1, "raw_complete", false)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_raw_removals WHERE
	    NOT EXISTS (SELECT 1 FROM identity_assignments) AND NOT EXISTS (SELECT 1 FROM identity_keys)
	    AND NOT EXISTS (SELECT 1 FROM identity_claims) AND NOT EXISTS (SELECT 1 FROM raw_event_actor_keys)
	    AND NOT EXISTS (SELECT 1 FROM source_accounts)
	    AND NOT EXISTS (SELECT 1 FROM raw_event_normalization_state)`) != 4 {
		t.Fatal("raw cleanup incomplete")
	}
	if _, err := f.s.TrackGitHubAccount(ctx, f.forge.ID, account); err == nil {
		t.Fatal("recreated erased account")
	}
	if err := f.s.ReplaceNormalizedActions(ctx, f.rawEventID, 3, []NormalizedActionInput{{
		ActionKey: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err == nil {
		t.Fatal("normalized deleted original")
	}
	if _, err := f.s.SaveRawEvent(ctx, RawEventInput{ForgeInstanceID: f.forge.ID, ExternalID: "identity-generation-event",
		Kind: "change", Payload: []byte(`{}`), PayloadSchemaVersion: 1}); err == nil {
		t.Fatal("recreated original")
	}
	restoreCleanup(t, f, "raw")
	testOtherScan(t, f)
}

func restoreCleanup(t *testing.T, f identityNormalizationFixture, stage string) {
	t.Helper()
	ctx := t.Context()
	if os.Getenv("UATU_DRILL_SOCKET") != "" {
		var schema string
		if err := f.s.db.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, "bash", "../../test/e2e/derived_restore.sh", schema, stage)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s restore: %v\n%s", stage, err, output)
		}
		t.Logf("%s", output)
	}
}

func testOtherScan(t *testing.T, f identityNormalizationFixture) {
	t.Helper()
	ctx := t.Context()
	other := newAssignedPerson(t, f.s, f.forge, "Other", "other")
	if _, err := f.s.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: IdentityKey{Kind: "login", Value: "Octocat", Normalized: "octocat", ForgeInstanceID: &f.forge.ID},
		PersonID:    other.person.ID, Method: "test", Disposition: "accepted",
	}); err == nil {
		t.Fatal("recreated erased login")
	}
	if _, err := f.s.EnqueueCollectionJob(ctx, CollectionJobInput{
		PersonID: other.person.ID, ForgeInstanceID: f.forge.ID, SourceKey: "forge",
		Window: event.Window{To: time.Now().UTC()},
	}); err != nil {
		t.Fatal(err)
	}
	claim, found, err := f.s.ClaimCollectionJob(ctx, "worker", time.Minute)
	if err != nil || !found {
		t.Fatalf("claim other scan: %t, %v", found, err)
	}
	actor := func(login string) event.Actor {
		return event.Actor{Key: event.ActorKey{ForgeInstanceID: &f.forge.ID,
			IdentityKey: identity.Key{Kind: identity.KindLogin, Value: login}}, Role: "author"}
	}
	page := event.Page{NextCursor: "next", Events: []event.RawEvent{
		actorValidationRaw(f.forge.ID, "identity-generation-event", actor("other")),
		actorValidationRaw(f.forge.ID, "new", actor("OCTOCAT")),
		actorValidationRaw(f.forge.ID, "allowed", actor("other")),
	}}
	if _, err := f.s.PersistCollectionPage(ctx, claim, page, event.FetchReport{}, true, 1, uuid.Nil); err != nil {
		t.Fatal(err)
	}
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE external_id = 'allowed'
		AND (SELECT count(*) FROM raw_events) = 1 AND (SELECT count(*) FROM normalization_jobs) = 1`) != 1 {
		t.Fatal("other scan restored erased data or lost unrelated evidence")
	}
}

func TestRawErasureEarly(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	seedDerivedDrill(t, f, false)
	finishDerived(t, f, 1)
	checkRaw(t, f, "early", 1, "early", false)
	if _, _, err := runCleanupDrill(t, f, "stale", 2, 1, "raw", eraseRawTx); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("stale policy: %v", err)
	}
}

func TestRawErasureAmbiguous(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	seedCleanupDrill(t, f, false, 91)
	finishDerived(t, f, 1)
	if _, err := f.s.db.Exec(t.Context(), `UPDATE raw_events SET actor_keys =
		jsonb_set(actor_keys, '{0,key,identity_key,value}', '"unknown"')`); err != nil {
		t.Fatal(err)
	}
	checkRaw(t, f, "ambiguous", 1, "review_required", false)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events WHERE NOT EXISTS (SELECT 1 FROM privacy_raw_batches)`) != 1 {
		t.Fatal("erased original with inconsistent actor index")
	}
}

func TestRawErasurePartialHold(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	other := newAssignedPerson(t, f.s, f.forge, "Other", "other")
	author := EventPersonInput{PersonID: f.person.ID, Role: "author", IdentityClaimID: &f.claim.ID}
	saveLinkedEvent(t, f.s, f.forge, "exclusive", "org/repo", author)
	saveLinkedEvent(t, f.s, f.forge, "shared", "org/repo", author, other.as("reviewer"))
	if _, err := f.s.db.Exec(ctx, `
		UPDATE raw_events r SET source_key = original.source_key, actor_keys = original.actor_keys
		FROM raw_events original WHERE original.id = $1 AND r.id <> $1;
		INSERT INTO raw_event_actor_keys SELECT id,'login',forge_instance_id,'octocat' FROM raw_events WHERE id <> $1;
		UPDATE raw_events SET actor_keys = actor_keys ||
		    jsonb_build_array(jsonb_set(actor_keys->0, '{key,identity_key,value}', '"other"'))
		    WHERE external_id = 'shared';
		INSERT INTO raw_event_actor_keys SELECT id,'login',forge_instance_id,'other' FROM raw_events WHERE external_id = 'shared'`,
		pgx.QueryExecModeSimpleProtocol, f.rawEventID); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(time.Hour)
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "hold"}, PersonID: other.person.ID,
		LegalHoldUntil: &until, Reason: "shared evidence",
	}); err != nil {
		t.Fatal(err)
	}
	seedCleanupDrill(t, f, false, 91)
	finishDerived(t, f, 1)
	checkRaw(t, f, "single", 1, "more", false)
	if countRows(t, f.s, `SELECT count(*) FROM raw_events`) != 2 {
		t.Fatal("one-row limit was not respected")
	}
	// A page containing both an eligible record and a held original must
	// commit only the eligible removal, even on an idempotent retry.
	for _, replay := range []bool{false, true} {
		got, repeated, err := runCleanupDrill(t, f, "mixed", 1, 2, "raw", eraseRawTx)
		if err != nil || got != "more" || repeated != replay {
			t.Fatalf("mixed page: %s, replay=%t, err=%v", got, repeated, err)
		}
	}
	checkRaw(t, f, "blocked", 1, "review_required", false)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_raw_removals WHERE category = 'event'
	    AND NOT EXISTS (SELECT 1 FROM privacy_raw_batches WHERE complete)
	    AND (SELECT count(*) FROM identity_assignments) = 2
	    AND (SELECT count(*) FROM raw_events) = 1
	    AND EXISTS (SELECT 1 FROM raw_events r JOIN normalized_events n ON n.raw_event_id = r.id
	                JOIN event_people ep ON ep.normalized_event_id = n.id
	                WHERE r.external_id = 'shared' AND NOT n.is_current AND ep.person_id = $1)`, other.person.ID) != 2 {
		t.Fatal("partial page lost protected evidence or advanced to identity erasure")
	}
	restoreCleanup(t, f, "partial")
}

func TestRawErasureShared(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	other := newAssignedPerson(t, f.s, f.forge, "Other", "other")
	if _, err := f.s.db.Exec(ctx, `
		UPDATE raw_events SET actor_keys = actor_keys ||
		    jsonb_build_array(jsonb_set(actor_keys->0, '{key,identity_key,value}', '"other"'));
		INSERT INTO raw_event_actor_keys SELECT id,'login',forge_instance_id,'other' FROM raw_events;
		INSERT INTO event_people (normalized_event_id,person_id,role,occurred_at,identity_claim_id)
		SELECT id,$1,'reviewer',occurred_at,$2 FROM normalized_events`,
		pgx.QueryExecModeSimpleProtocol, other.person.ID, other.claimID); err != nil {
		t.Fatal(err)
	}
	seedCleanupDrill(t, f, false, 91)
	finishDerived(t, f, 1)
	checkRaw(t, f, "active", 1, "review_required", false)
	second := f
	second.person = other.person
	seedCleanupDrill(t, second, true, 91)
	checkRaw(t, second, "held", 1, "held", false)
	checkRaw(t, f, "shared", 1, "review_required", false)
	checkDeletionBatch(t, second, "paused", 1, 100, "held", false)
	checkDeletionBatch(t, f, "blocked", 1, 100, "review_required", false)
	if countRows(t, f.s, `SELECT count(*) FROM event_people WHERE person_id = $1 AND EXISTS (SELECT 1 FROM raw_events)`, other.person.ID) != 1 {
		t.Fatal("held original or contributor link lost")
	}
	release := true
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: other.person.ID, IdempotencyKey: "release"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", ReleaseHold: &release}); err != nil {
		t.Fatal(err)
	}
	checkDeletionBatch(t, second, "resume", 2, 100, "derived_complete", false)
	checkDeletionBatch(t, f, "blocked", 1, 100, "review_required", true)
	checkDeletionBatch(t, f, "released", 1, 100, "more", false)
	checkRaw(t, f, "keys", 1, "more", false)
	checkRaw(t, f, "done", 1, "raw_complete", false)
	checkRaw(t, second, "other-keys", 2, "more", false)
	checkRaw(t, second, "other-done", 2, "raw_complete", false)
	if countRows(t, f.s, `SELECT count(*) FROM privacy_raw_removals WHERE category='event'
	    AND NOT EXISTS (SELECT 1 FROM raw_events)`) != 1 {
		t.Fatal("shared original should be erased exactly once")
	}
	restoreCleanup(t, f, "raw")
}
