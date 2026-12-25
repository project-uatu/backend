// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

type identityNormalizationFixture struct {
	s          *Store
	person     Person
	forge      ForgeInstance
	rawEventID uuid.UUID
	occurredAt time.Time
	claim      IdentityClaim
}

func newIdentityNormalizationFixture(t *testing.T) identityNormalizationFixture {
	t.Helper()
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	forge := githubForge(t, s)
	claim, err := s.ClaimIdentity(t.Context(), IdentityClaimInput{
		IdentityKey: IdentityKey{Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &forge.ID},
		PersonID:    person.ID, Method: "test", AssertedBy: "test", Disposition: "accepted", Evidence: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("ClaimIdentity: %v", err)
	}
	occurredAt := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	rawEventID, err := s.SaveRawEvent(t.Context(), RawEventInput{
		ForgeInstanceID: forge.ID, ExternalID: "identity-generation-event", Kind: "change",
		OccurredAt: &occurredAt, Payload: json.RawMessage(`{}`), PayloadSchemaVersion: 1,
	})
	if err != nil {
		t.Fatalf("SaveRawEvent: %v", err)
	}
	actor := event.Actor{Key: event.ActorKey{
		IdentityKey: identity.Key{Kind: identity.KindLogin, Value: "octocat"}, ForgeInstanceID: &forge.ID,
	}, Role: "author"}
	actorJSON, err := json.Marshal([]event.Actor{actor})
	if err != nil {
		t.Fatalf("marshal actor: %v", err)
	}
	if _, err := s.db.Exec(t.Context(), `UPDATE raw_events SET source_key = $2, actor_keys = $3 WHERE id = $1`,
		rawEventID, SourceGitHubHistory, actorJSON); err != nil {
		t.Fatalf("set raw event source and actors: %v", err)
	}
	if _, err := s.db.Exec(t.Context(), `
		INSERT INTO raw_event_actor_keys (raw_event_id, kind, forge_instance_id, normalized_value)
		VALUES ($1, 'login', $2, 'octocat')`, rawEventID, forge.ID); err != nil {
		t.Fatalf("index raw actor: %v", err)
	}
	if err := s.ReplaceNormalizedActions(t.Context(), rawEventID, 1, []NormalizedActionInput{{
		ActionKey: "opened", Kind: "issue_opened", OccurredAt: occurredAt, Project: "org/repo",
	}}); err != nil {
		t.Fatalf("ReplaceNormalizedActions: %v", err)
	}
	var normalizedEventID uuid.UUID
	if err := s.db.QueryRow(t.Context(), `SELECT id FROM normalized_events WHERE raw_event_id = $1 AND is_current`, rawEventID).Scan(&normalizedEventID); err != nil {
		t.Fatalf("load normalized event: %v", err)
	}
	if err := s.ReplaceEventPeople(t.Context(), normalizedEventID, []EventPersonInput{{
		PersonID: person.ID, Role: "author", IdentityClaimID: &claim.ID,
	}}); err != nil {
		t.Fatalf("ReplaceEventPeople: %v", err)
	}
	return identityNormalizationFixture{s: s, person: person, forge: forge, rawEventID: rawEventID, occurredAt: occurredAt, claim: claim}
}

func TestStoreIdentityNormalizationGenerationLifecycle(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	var operation IdentityOperation
	_, err := f.s.ExecuteIdentityOperation(ctx, IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: f.person.ID, IdempotencyKey: "generation-1", Request: json.RawMessage(`{}`),
	}, func(ctx context.Context, tx pgx.Tx, candidate *IdentityOperation) (json.RawMessage, error) {
		operation = *candidate
		if err := queueIdentityOperationRenormalization(ctx, tx, candidate, identity.KindLogin, "octocat", &f.forge.ID); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"ok":true}`), nil
	})
	if err != nil {
		t.Fatalf("ExecuteIdentityOperation: %v", err)
	}
	if operation.NormalizerVersion < 1000 {
		t.Errorf("normalizer version = %d, want identity generation >= 1000", operation.NormalizerVersion)
	}
	var current, pending, jobs int
	if err := f.s.db.QueryRow(ctx, `SELECT count(*) FROM normalized_events WHERE raw_event_id = $1 AND is_current`, f.rawEventID).Scan(&current); err != nil {
		t.Fatalf("count current events: %v", err)
	}
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) FROM raw_event_normalization_state
		WHERE raw_event_id = $1 AND pending_version = $2 AND identity_operation_id = $3`,
		f.rawEventID, operation.NormalizerVersion, operation.ID).Scan(&pending); err != nil {
		t.Fatalf("count pending state: %v", err)
	}
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) FROM normalization_jobs
		WHERE raw_event_id = $1 AND normalizer_version = $2 AND identity_operation_id = $3 AND status = 'queued'`,
		f.rawEventID, operation.NormalizerVersion, operation.ID).Scan(&jobs); err != nil {
		t.Fatalf("count normalization jobs: %v", err)
	}
	if current != 0 || pending != 1 || jobs != 1 {
		t.Errorf("current/pending/jobs = %d/%d/%d, want 0/1/1", current, pending, jobs)
	}
	intervals, err := f.s.CoverageForPerson(ctx, f.person.ID, f.occurredAt.Add(-time.Hour), f.occurredAt.Add(time.Hour))
	if err != nil {
		t.Fatalf("CoverageForPerson: %v", err)
	}
	if len(intervals) != 1 || intervals[0].Status != "gap" || intervals[0].GapReason != "identity re-normalization pending" {
		t.Errorf("pending coverage = %+v, want one identity gap", intervals)
	}

	claim, found, err := f.s.ClaimIdentityNormalizationJob(ctx, "worker-one", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob = found %t, err %v; want true, nil", found, err)
	}
	if claim.IdentityOperationID != operation.ID || claim.NormalizerVersion != operation.NormalizerVersion {
		t.Errorf("claim = %+v, want operation %s generation %d", claim, operation.ID, operation.NormalizerVersion)
	}
	if err := f.s.CompleteNormalization(ctx, claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization: %v", err)
	}
	var version, pendingAfter int
	if err := f.s.db.QueryRow(ctx, `
		SELECT active_version, COALESCE(pending_version, 0) FROM raw_event_normalization_state WHERE raw_event_id = $1`,
		f.rawEventID).Scan(&version, &pendingAfter); err != nil {
		t.Fatalf("load normalization state: %v", err)
	}
	if version != operation.NormalizerVersion || pendingAfter != 0 {
		t.Errorf("state = version %d pending %d, want %d and no pending generation", version, pendingAfter, operation.NormalizerVersion)
	}
	var links int
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ne.normalizer_version = $2
		  AND ep.person_id = $3 AND ep.role = 'author'`,
		f.rawEventID, operation.NormalizerVersion, f.person.ID).Scan(&links); err != nil {
		t.Fatalf("count current links: %v", err)
	}
	if links != 1 {
		t.Errorf("current identity links = %d, want 1", links)
	}
	intervals, err = f.s.CoverageForPerson(ctx, f.person.ID, f.occurredAt.Add(-time.Hour), f.occurredAt.Add(time.Hour))
	if err != nil {
		t.Fatalf("CoverageForPerson after completion: %v", err)
	}
	for _, interval := range intervals {
		if interval.GapReason == "identity re-normalization pending" {
			t.Errorf("pending gap remains after completion: %+v", interval)
		}
	}
}
