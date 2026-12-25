// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func TestValidateStoredActors_legacyMalformedRows(t *testing.T) {
	forgeID := uuid.New()
	otherForgeID := uuid.New()
	login := event.Actor{Key: event.ActorKey{
		IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "Dev"},
		ForgeInstanceID: &forgeID,
	}, Role: "author"}
	tests := []struct {
		name    string
		actors  []event.Actor
		wantErr bool
	}{
		{name: "canonical actors", actors: []event.Actor{login}},
		{name: "null actors", actors: nil},
		{name: "malformed email", actors: []event.Actor{{Key: event.ActorKey{
			IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "not-an-email"},
		}, Role: "author"}}, wantErr: true},
		{name: "login whitespace", actors: []event.Actor{{Key: event.ActorKey{
			IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "dev user"},
			ForgeInstanceID: &forgeID,
		}, Role: "author"}}, wantErr: true},
		{name: "cross forge actor", actors: []event.Actor{{Key: event.ActorKey{
			IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "dev"},
			ForgeInstanceID: &otherForgeID,
		}, Role: "author"}}, wantErr: true},
		{name: "duplicate actor role", actors: []event.Actor{login, login}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			raw := event.RawEvent{ForgeInstanceID: forgeID, Actors: test.actors}
			err := validateStoredActors(&raw, "github")
			if (err != nil) != test.wantErr {
				t.Errorf("validateStoredActors() error = %v, wantErr %t", err, test.wantErr)
			}
		})
	}
}

func TestValidateStoredActors_alternateUUIDForms(t *testing.T) {
	forgeID := uuid.New()
	canonical := forgeID.String()
	for _, form := range []string{
		canonical,
		strings.ReplaceAll(canonical, "-", ""),
		"{" + canonical + "}",
		"urn:uuid:" + canonical,
		strings.ToUpper("urn:uuid:") + canonical,
	} {
		t.Run(form, func(t *testing.T) {
			var actors []event.Actor
			if err := json.Unmarshal([]byte(actorJSONWithForge(form)), &actors); err != nil {
				t.Fatalf("decode actors with forge %q: %v", form, err)
			}
			raw := event.RawEvent{ForgeInstanceID: forgeID, Actors: actors}
			if err := validateStoredActors(&raw, "github"); err != nil {
				t.Errorf("validateStoredActors(forge %q) error = %v, want nil", form, err)
			}
		})
	}
}

func TestStore_legacyMalformedRowsRequireExplicitRemediation(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	forge, err := s.CreateForgeInstance(ctx, "github", "https://github.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	person, err := s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	runID := uuid.New()
	if _, err := s.db.Exec(ctx, `
		INSERT INTO sync_runs
			(id, person_id, forge_instance_id, source_key, status, started_at, finished_at)
		VALUES ($1, $2, $3, 'legacy', 'succeeded', now() - interval '1 day', now())`,
		runID, person.ID, forge.ID); err != nil {
		t.Fatalf("insert sync run: %v", err)
	}

	const payload = `{"keep":"malformed"}`
	const actors = `[{"key":{"identity_key":{"kind":"email","value":"not-an-email"}},"role":"author"}]`
	rawID := uuid.New()
	if _, err := s.db.Exec(ctx, `
		INSERT INTO raw_events
			(id, forge_instance_id, external_id, source_key, kind, occurred_at, payload,
			 payload_schema_version, actor_keys)
		VALUES ($1, $2, 'legacy-malformed', 'legacy', 'activity', now() - interval '1 hour',
		        $3::jsonb, 1, $4::jsonb)`, rawID, forge.ID, payload, actors); err != nil {
		t.Fatalf("insert legacy raw event: %v", err)
	}
	if _, err := s.db.Exec(ctx, `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version, due_at)
		VALUES ($1, 1, now() - interval '1 minute')`, rawID); err != nil {
		t.Fatalf("insert legacy normalization job: %v", err)
	}
	validID := uuid.New()
	if _, err := s.db.Exec(ctx, `
		INSERT INTO raw_events
			(id, forge_instance_id, external_id, source_key, kind, payload, payload_schema_version, actor_keys)
		VALUES ($1, $2, 'legacy-valid', 'legacy', 'activity', '{"keep":"valid"}'::jsonb, 1, '[]'::jsonb)`,
		validID, forge.ID); err != nil {
		t.Fatalf("insert valid raw event: %v", err)
	}
	if _, err := s.db.Exec(ctx, `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version)
		VALUES ($1, 1)`, validID); err != nil {
		t.Fatalf("insert valid normalization job: %v", err)
	}

	claim, found, err := s.ClaimNormalizationJob(ctx, "normalizer", 1, time.Minute)
	if err != nil || !found || claim.RawEventID != validID {
		t.Fatalf("ClaimNormalizationJob(legacy) = %+v, %t, %v; want next valid claim for %s", claim, found, err, validID)
	}
	if err := s.CompleteNormalization(ctx, claim, nil); err != nil {
		t.Fatalf("CompleteNormalization(valid after quarantine): %v", err)
	}
	var status, reason string
	if err := s.db.QueryRow(ctx, `
		SELECT status, last_error FROM normalization_jobs WHERE raw_event_id = $1`, rawID).
		Scan(&status, &reason); err != nil {
		t.Fatalf("load quarantined job: %v", err)
	}
	if status != "failed" || reason != LegacyActorQuarantineReason {
		t.Errorf("quarantined job = %q, %q; want failed, %q", status, reason, LegacyActorQuarantineReason)
	}
	assertLegacyRawJSON(t, s, rawID, payload, actors)
	if got := countRows(t, s, "SELECT count(*) FROM sync_coverage WHERE gap_reason = $1", LegacyActorQuarantineReason); got != 0 {
		t.Errorf("automatic legacy coverage gaps = %d, want 0", got)
	}
	if _, found, err := s.ClaimNormalizationJob(ctx, "normalizer", 1, time.Minute); err != nil || found {
		t.Errorf("ClaimNormalizationJob(quarantined) = found %t, err %v; want no automatic retry", found, err)
	}

	// Re-collection may acknowledge a page, but it must not rewrite quarantined evidence
	// or clear the failed normalization job.
	job, err := s.EnqueueCollectionJob(ctx, CollectionJobInput{
		PersonID: person.ID, ForgeInstanceID: forge.ID, SourceKey: "legacy",
		Window: event.Window{To: time.Now().UTC()},
	})
	if err != nil {
		t.Fatalf("EnqueueCollectionJob: %v", err)
	}
	collection, found, err := s.ClaimCollectionJob(ctx, "collector", time.Minute)
	if err != nil || !found || collection.ID != job.ID {
		t.Fatalf("ClaimCollectionJob = %+v, %t, %v; want claimed legacy job", collection, found, err)
	}
	changed := event.RawEvent{
		ForgeInstanceID: forge.ID, Source: "legacy", ExternalID: "legacy-malformed", Kind: "activity",
		Payload: json.RawMessage(`{"keep":"replacement"}`), PayloadSchemaVersion: 1,
	}
	if _, err := s.PersistCollectionPage(ctx, collection, event.Page{Events: []event.RawEvent{changed}, Done: true},
		event.FetchReport{}, true, 1, uuid.Nil); err != nil {
		t.Fatalf("PersistCollectionPage(quarantined legacy): %v", err)
	}
	assertLegacyRawJSON(t, s, rawID, payload, actors)
	if err := s.db.QueryRow(ctx, `SELECT status FROM normalization_jobs WHERE raw_event_id = $1`, rawID).
		Scan(&status); err != nil {
		t.Fatalf("reload quarantined job: %v", err)
	}
	if status != "failed" {
		t.Errorf("job status after re-collection = %q, want failed", status)
	}
	// Remediation is deliberate: repair the stored actors and explicitly requeue the job.
	if _, err := s.db.Exec(ctx, `
		UPDATE raw_events SET actor_keys = '[]'::jsonb WHERE id = $1`, rawID); err != nil {
		t.Fatalf("repair legacy actors: %v", err)
	}
	if _, err := s.db.Exec(ctx, `
		UPDATE normalization_jobs SET status = 'queued', last_error = '', attempts = 0
		WHERE raw_event_id = $1`, rawID); err != nil {
		t.Fatalf("explicitly requeue legacy job: %v", err)
	}
	claim, found, err = s.ClaimNormalizationJob(ctx, "normalizer-remediated", 1, time.Minute)
	if err != nil || !found || claim.RawEventID != rawID {
		t.Fatalf("ClaimNormalizationJob(remediated) = %+v, %t, %v; want normal claim for %s", claim, found, err, rawID)
	}
	if err := s.CompleteNormalization(ctx, claim, nil); err != nil {
		t.Fatalf("CompleteNormalization(remediated): %v", err)
	}
	if err := s.db.QueryRow(ctx, `SELECT status FROM normalization_jobs WHERE raw_event_id = $1`, rawID).
		Scan(&status); err != nil {
		t.Fatalf("load remediated job: %v", err)
	}
	if status != "succeeded" {
		t.Errorf("remediated job status = %q, want succeeded", status)
	}
}

func TestStore_normalizedActionErrorsAreNotLegacyQuarantine(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	forge, err := s.CreateForgeInstance(ctx, "github", "https://github.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	rawID := uuid.New()
	if _, err := s.db.Exec(ctx, `
		INSERT INTO raw_events
			(id, forge_instance_id, external_id, source_key, kind, payload, payload_schema_version, actor_keys)
		VALUES ($1, $2, 'valid-raw-invalid-action', 'legacy', 'activity', '{}'::jsonb, 1, '[]'::jsonb)`,
		rawID, forge.ID); err != nil {
		t.Fatalf("insert valid raw event: %v", err)
	}
	if _, err := s.db.Exec(ctx, `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version)
		VALUES ($1, 1)`, rawID); err != nil {
		t.Fatalf("insert normalization job: %v", err)
	}
	claim, found, err := s.ClaimNormalizationJob(ctx, "normalizer", 1, time.Minute)
	if err != nil || !found || claim.RawEventID != rawID {
		t.Fatalf("ClaimNormalizationJob(valid raw) = %+v, %t, %v; want a normal claim", claim, found, err)
	}
	action := event.Action{
		Key: "opened", Kind: "change_opened", OccurredAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		Actors: []event.Actor{{Key: event.ActorKey{
			IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "not-an-email"},
		}, Role: "author"}},
	}
	err = s.CompleteNormalization(ctx, claim, []event.Action{action})
	if err == nil || errors.Is(err, ErrLegacyActorQuarantine) {
		t.Errorf("CompleteNormalization(invalid normalizer output) error = %v, want an ordinary normalization error", err)
	}
}

func actorObjectWithForge(forge string) string {
	return fmt.Sprintf(`{"key":{"identity_key":{"kind":"login","value":"dev"},"forge_instance_id":%q},"role":"author"}`, forge)
}

func actorJSONWithForge(forge string) string {
	return "[" + actorObjectWithForge(forge) + "]"
}

func assertLegacyRawJSON(t *testing.T, s *Store, rawID uuid.UUID, wantPayload, wantActors string) {
	t.Helper()
	var gotPayload, gotActors string
	if err := s.db.QueryRow(t.Context(), `
		SELECT payload::text, actor_keys::text FROM raw_events WHERE id = $1`, rawID).
		Scan(&gotPayload, &gotActors); err != nil {
		t.Fatalf("load raw evidence: %v", err)
	}
	assertJSONEqual(t, gotPayload, wantPayload)
	assertJSONEqual(t, gotActors, wantActors)
}

func assertJSONEqual(t *testing.T, got, want string) {
	t.Helper()
	var gotValue, wantValue any
	if err := json.Unmarshal([]byte(got), &gotValue); err != nil {
		t.Fatalf("decode actual JSON %q: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &wantValue); err != nil {
		t.Fatalf("decode expected JSON %q: %v", want, err)
	}
	if !reflect.DeepEqual(gotValue, wantValue) {
		t.Errorf("JSON = %s, want %s", got, want)
	}
}
