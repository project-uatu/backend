// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
)

func TestStoreExecuteIdentitySplitCreatesTargetAndQueuesGeneration(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	input := IdentitySplitInput{
		Operation: IdentityOperationInput{IdempotencyKey: "split-1"},
		PersonID:  f.person.ID,
		Keys: []IdentityKey{{
			Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &f.forge.ID,
		}},
	}
	result, replayed, err := f.s.ExecuteIdentitySplit(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentitySplit: %v", err)
	}
	if replayed || result.TargetPersonID == uuid.Nil || result.TargetPersonID == f.person.ID ||
		len(result.ClaimIDs) != 1 || result.NormalizerVersion < 1000 {
		t.Errorf("split result = %+v, replayed %t; want a new target and generation", result, replayed)
	}
	var assignedPerson, assignedClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ia.person_id, ia.claim_id FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		f.forge.ID).Scan(&assignedPerson, &assignedClaim); err != nil {
		t.Fatalf("load split assignment: %v", err)
	}
	if assignedPerson != result.TargetPersonID || assignedClaim != result.ClaimIDs[0] {
		t.Errorf("assignment = %s/%s, want target %s and claim %s", assignedPerson, assignedClaim, result.TargetPersonID, result.ClaimIDs[0])
	}
	var oldDisposition string
	if err := f.s.db.QueryRow(t.Context(), `SELECT disposition FROM identity_claims WHERE id = $1`, f.claim.ID).Scan(&oldDisposition); err != nil {
		t.Fatalf("load old claim: %v", err)
	}
	if oldDisposition != "superseded" {
		t.Errorf("old claim disposition = %q, want superseded", oldDisposition)
	}
	var jobs int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM normalization_jobs WHERE identity_operation_id = $1 AND status = 'queued'`,
		result.OperationID).Scan(&jobs); err != nil {
		t.Fatalf("count split jobs: %v", err)
	}
	if jobs != 1 {
		t.Errorf("split jobs = %d, want 1", jobs)
	}
	second, replayed, err := f.s.ExecuteIdentitySplit(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentitySplit(replay): %v", err)
	}
	if !replayed || second.TargetPersonID != result.TargetPersonID || second.ClaimIDs[0] != result.ClaimIDs[0] {
		t.Errorf("split replay = %+v, %t; want original target and claim", second, replayed)
	}

	claim, found, err := f.s.ClaimIdentityNormalizationJob(t.Context(), "split-worker", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob(split) = found %t, err %v", found, err)
	}
	if err := f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(split): %v", err)
	}
	var currentPerson, currentClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ep.person_id, ep.identity_claim_id FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ne.normalizer_version = $2
		  AND ep.role = 'author'`, f.rawEventID, result.NormalizerVersion).Scan(&currentPerson, &currentClaim); err != nil {
		t.Fatalf("load split current link: %v", err)
	}
	if currentPerson != result.TargetPersonID || currentClaim != result.ClaimIDs[0] {
		t.Errorf("current link = %s/%s, want target %s and claim %s", currentPerson, currentClaim, result.TargetPersonID, result.ClaimIDs[0])
	}
}

func TestStoreExecuteIdentitySplitRejectsInvalidSelections(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	other, err := f.s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(other): %v", err)
	}
	if _, err := f.s.ClaimIdentity(t.Context(), IdentityClaimInput{
		IdentityKey: IdentityKey{Kind: "login", Value: "other", Normalized: "other", ForgeInstanceID: &f.forge.ID},
		PersonID:    other.ID, Method: "test", Disposition: "accepted", Evidence: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("ClaimIdentity(other): %v", err)
	}
	tests := []struct {
		name  string
		input IdentitySplitInput
		want  error
	}{
		{name: "missing key", input: IdentitySplitInput{
			Operation: IdentityOperationInput{IdempotencyKey: "missing-key"}, PersonID: f.person.ID,
			Keys: []IdentityKey{{Kind: "login", Value: "missing", Normalized: "missing", ForgeInstanceID: &f.forge.ID}},
		}, want: ErrNotFound},
		{name: "key assigned elsewhere", input: IdentitySplitInput{
			Operation: IdentityOperationInput{IdempotencyKey: "other-key"}, PersonID: f.person.ID,
			Keys: []IdentityKey{{Kind: "login", Value: "other", Normalized: "other", ForgeInstanceID: &f.forge.ID}},
		}, want: ErrIdentityConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := f.s.ExecuteIdentitySplit(t.Context(), tt.input)
			if !errors.Is(err, tt.want) {
				t.Errorf("ExecuteIdentitySplit error = %v, want %v", err, tt.want)
			}
		})
	}
	if _, _, err := f.s.ExecuteIdentitySplit(t.Context(), IdentitySplitInput{
		Operation: IdentityOperationInput{IdempotencyKey: "same-target"}, PersonID: f.person.ID, TargetPersonID: f.person.ID,
		Keys: []IdentityKey{{Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &f.forge.ID}},
	}); err == nil {
		t.Error("ExecuteIdentitySplit(source as target) error = nil, want validation error")
	}
	if _, _, err := f.s.ExecuteIdentitySplit(t.Context(), IdentitySplitInput{
		Operation: IdentityOperationInput{IdempotencyKey: "empty-selection"}, PersonID: f.person.ID,
	}); err == nil {
		t.Error("ExecuteIdentitySplit(empty selection) error = nil, want validation error")
	}
}
