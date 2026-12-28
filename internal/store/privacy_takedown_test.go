// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func TestStore_takedownBlocksNewWork(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	input := PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "remove"},
		PersonID:  f.person.ID, Reason: "removal requested",
	}
	expired := time.Now().UTC().Add(-time.Hour)
	input.LegalHoldUntil = &expired
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, input); !errors.Is(err, ErrExpiredHold) {
		t.Fatalf("expired hold = %v, want ErrExpiredHold", err)
	}
	input.LegalHoldUntil = nil
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, input); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.APIPersonByID(ctx, f.person.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("profile after takedown = %v, want ErrNotFound", err)
	}
	for _, search := range []string{"", "octocat"} {
		people, more, err := f.s.ListAPIPersons(ctx, search, uuid.Nil, 1)
		if err != nil || len(people) != 0 || more {
			t.Errorf("roster %q = %v, %t, %v; want empty", search, people, more, err)
		}
	}
	err := f.s.UpdatePersonIdentifiers(ctx, f.person.ID, f.forge.ID,
		[]APIIdentity{{Kind: identity.KindLogin, Value: "alias"}}, nil)
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("adding alias = %v, want ErrNotFound", err)
	}
	_, err = f.s.EnqueueCollectionJob(ctx, CollectionJobInput{
		PersonID: f.person.ID, ForgeInstanceID: f.forge.ID, SourceKey: SourceGitHubHistory, OnboardingLogin: "octocat",
	})
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("enqueue = %v, want ErrNotFound", err)
	}
	// A restored or older worker's queued job must also be unclaimable.
	if _, err := f.s.db.Exec(ctx, `INSERT INTO jobs (id, person_id, forge_instance_id, source_key, status)
		VALUES ($1, $2, $3, 'test', 'queued')`, uuid.New(), f.person.ID, f.forge.ID); err != nil {
		t.Fatal(err)
	}
	if _, found, err := f.s.ClaimCollectionJob(ctx, "worker", time.Minute); err != nil || found {
		t.Errorf("claim = %t, %v; want no work", found, err)
	}
	if _, replay, err := f.s.ExecutePrivacyTakedown(ctx, input); err != nil || !replay {
		t.Errorf("replay = %t, %v; want original result", replay, err)
	}
}

func TestStoreExecutePrivacyTakedownStopsCollectionAndHidesAssociations(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	runID := uuid.New()
	if _, err := f.s.db.Exec(t.Context(), `
		INSERT INTO sync_runs (id, person_id, forge_instance_id, source_key, status)
		VALUES ($1, $2, $3, 'github_history', 'running')`, runID, f.person.ID, f.forge.ID); err != nil {
		t.Fatalf("insert sync run: %v", err)
	}
	jobID := uuid.New()
	if _, err := f.s.db.Exec(t.Context(), `
		INSERT INTO jobs (id, person_id, forge_instance_id, source_key, status, sync_run_id)
		VALUES ($1, $2, $3, 'github_history', 'queued', $4)`, jobID, f.person.ID, f.forge.ID, runID); err != nil {
		t.Fatalf("insert collection job: %v", err)
	}
	legalHold := time.Now().Add(72 * time.Hour).UTC()
	input := PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "takedown-1"},
		PersonID:  f.person.ID, Reason: "requested removal", LegalHoldUntil: &legalHold,
	}
	result, replayed, err := f.s.ExecutePrivacyTakedown(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecutePrivacyTakedown: %v", err)
	}
	if replayed || result.OperationID == uuid.Nil || result.PersonID != f.person.ID ||
		result.TakedownAt.IsZero() || result.DeletionState != "takedown_pending" ||
		result.LegalHoldUntil == nil || !result.LegalHoldUntil.Equal(legalHold) {
		t.Errorf("takedown result = %+v, replayed %t; want pending state and legal hold", result, replayed)
	}
	var state string
	var rawDays int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT deletion_state, (retention_policy->>'raw_days')::int FROM privacy_states WHERE person_id = $1`, f.person.ID).Scan(&state, &rawDays); err != nil {
		t.Fatalf("load privacy state: %v", err)
	}
	if state != "takedown_pending" || rawDays != 90 {
		t.Errorf("privacy state = %s, raw days %d; want takedown_pending and 90", state, rawDays)
	}
	var jobStatus, runStatus string
	if err := f.s.db.QueryRow(t.Context(), `SELECT status FROM jobs WHERE id = $1`, jobID).Scan(&jobStatus); err != nil {
		t.Fatalf("load collection job: %v", err)
	}
	if err := f.s.db.QueryRow(t.Context(), `SELECT status FROM sync_runs WHERE id = $1`, runID).Scan(&runStatus); err != nil {
		t.Fatalf("load sync run: %v", err)
	}
	if jobStatus != "canceled" || runStatus != "canceled" {
		t.Errorf("job/run status = %s/%s, want canceled/canceled", jobStatus, runStatus)
	}
	var current int
	if err := f.s.db.QueryRow(t.Context(), `SELECT count(*) FROM normalized_events WHERE raw_event_id = $1 AND is_current`, f.rawEventID).Scan(&current); err != nil {
		t.Fatalf("count current events: %v", err)
	}
	if current != 0 {
		t.Errorf("current normalized events = %d, want 0", current)
	}
	second, replayed, err := f.s.ExecutePrivacyTakedown(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecutePrivacyTakedown(replay): %v", err)
	}
	if !replayed || second.OperationID != result.OperationID || !second.TakedownAt.Equal(result.TakedownAt) {
		t.Errorf("takedown replay = %+v, %t; want original result", second, replayed)
	}

	if _, err := f.s.db.Exec(t.Context(), `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version) VALUES ($1, 1)`, f.rawEventID); err != nil {
		t.Fatalf("enqueue normalization after takedown: %v", err)
	}
	claim, found, err := f.s.ClaimNormalizationJob(t.Context(), "ordinary-worker", 1, time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimNormalizationJob = found %t, err %v", found, err)
	}
	if err := f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(after takedown): %v", err)
	}
	var links int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ep.person_id = $2`, f.rawEventID, f.person.ID).Scan(&links); err != nil {
		t.Fatalf("count links after takedown: %v", err)
	}
	if links != 0 {
		t.Errorf("current links after takedown = %d, want 0", links)
	}

	input.Operation.IdempotencyKey = "takedown-2"
	if _, _, err := f.s.ExecutePrivacyTakedown(t.Context(), input); !errors.Is(err, ErrIdentityConflict) {
		t.Errorf("second takedown error = %v, want ErrIdentityConflict", err)
	}
}
