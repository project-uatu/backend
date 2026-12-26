// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
)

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
