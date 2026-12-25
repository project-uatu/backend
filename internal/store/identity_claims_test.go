// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
)

func TestStoreExecuteIdentityClaimSubmissionIsNonMutatingAndIdempotent(t *testing.T) {
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	forge := githubForge(t, s)
	input := IdentityClaimSubmissionInput{
		Operation: IdentityOperationInput{
			IdempotencyKey: "submit-1", Actor: "api", RequestID: "request-1",
			Request: json.RawMessage(`{"kind":"login","value":"octocat","forge":"github.com","disposition":"proposed","evidence":{}}`),
		},
		Claim: IdentityClaimInput{
			IdentityKey: IdentityKey{
				Kind: "login", Value: "OctoCat", Normalized: "octocat", ForgeInstanceID: &forge.ID,
			},
			PersonID: person.ID, Method: "api_claim", AssertedBy: "api", Disposition: "proposed",
			Evidence: json.RawMessage(`{}`),
		},
	}
	first, replayed, err := s.ExecuteIdentityClaimSubmission(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityClaimSubmission(first): %v", err)
	}
	if replayed || first.OperationID == uuid.Nil || first.ClaimID == uuid.Nil || first.PersonID != person.ID || first.Disposition != "proposed" {
		t.Errorf("first result = %+v, replayed %t; want a new proposed claim", first, replayed)
	}
	replayInput := input
	replayInput.Operation.Request = json.RawMessage(`{"ignored":"caller metadata"}`)
	second, replayed, err := s.ExecuteIdentityClaimSubmission(t.Context(), replayInput)
	if err != nil {
		t.Fatalf("ExecuteIdentityClaimSubmission(replay): %v", err)
	}
	if !replayed || second.ClaimID != first.ClaimID || second.OperationID != first.OperationID {
		t.Errorf("replay = %+v, %t; want the original claim", second, replayed)
	}
	var assignments, claims int
	if err := s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		forge.ID).Scan(&assignments); err != nil {
		t.Fatalf("count assignments: %v", err)
	}
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM identity_claims WHERE id = $1`, first.ClaimID).Scan(&claims); err != nil {
		t.Fatalf("count claims: %v", err)
	}
	if assignments != 0 || claims != 1 {
		t.Errorf("assignments/claims = %d/%d, want 0/1", assignments, claims)
	}
	var storedResult string
	if err := s.db.QueryRow(t.Context(), `SELECT result::text FROM identity_operations WHERE id = $1`, first.OperationID).Scan(&storedResult); err != nil {
		t.Fatalf("load operation result: %v", err)
	}
	if storedResult == "" {
		t.Fatal("stored operation result is empty")
	}
	for _, private := range []string{"OctoCat", "octocat", "evidence"} {
		if strings.Contains(storedResult, private) {
			t.Errorf("stored result contains %q: %s", private, storedResult)
		}
	}

	changed := input
	changed.Claim.IdentityKey.Normalized = "other"
	if _, _, err := s.ExecuteIdentityClaimSubmission(t.Context(), changed); !errors.Is(err, ErrIdempotencyConflict) {
		t.Errorf("changed request error = %v, want ErrIdempotencyConflict", err)
	}
}

func TestStoreExecuteIdentityClaimSubmissionRecordsConflictWithoutReassignment(t *testing.T) {
	s := testStore(t)
	firstPerson, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(first): %v", err)
	}
	secondPerson, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(second): %v", err)
	}
	forge := githubForge(t, s)
	key := IdentityKey{Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &forge.ID}
	if _, err := s.ClaimIdentity(t.Context(), IdentityClaimInput{
		IdentityKey: key, PersonID: firstPerson.ID, Method: "test", AssertedBy: "test",
		Disposition: "accepted", Evidence: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("ClaimIdentity(initial): %v", err)
	}
	result, replayed, err := s.ExecuteIdentityClaimSubmission(t.Context(), IdentityClaimSubmissionInput{
		Operation: IdentityOperationInput{
			IdempotencyKey: "conflict-1", Request: json.RawMessage(`{"kind":"login","value":"octocat","disposition":"conflict"}`),
		},
		Claim: IdentityClaimInput{
			IdentityKey: key, PersonID: secondPerson.ID, Method: "api_claim", AssertedBy: "api",
			Disposition: "conflict", Evidence: json.RawMessage(`{}`),
		},
	})
	if err != nil {
		t.Fatalf("ExecuteIdentityClaimSubmission(conflict): %v", err)
	}
	if replayed || result.Disposition != "conflict" {
		t.Errorf("conflict result = %+v, replayed %t", result, replayed)
	}
	var assignedPerson uuid.UUID
	if err := s.db.QueryRow(t.Context(), `
		SELECT ia.person_id FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		forge.ID).Scan(&assignedPerson); err != nil {
		t.Fatalf("load assignment: %v", err)
	}
	if assignedPerson != firstPerson.ID {
		t.Errorf("assigned person = %s, want original person %s", assignedPerson, firstPerson.ID)
	}
}

func TestStoreExecuteIdentityClaimSubmissionAcceptedQueuesGeneration(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	input := IdentityClaimSubmissionInput{
		Operation: IdentityOperationInput{IdempotencyKey: "accepted-1"},
		Claim: IdentityClaimInput{
			IdentityKey: IdentityKey{Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &f.forge.ID},
			PersonID:    f.person.ID, Method: "manual", AssertedBy: "api", ReviewedBy: "reviewer",
			Disposition: "accepted", Evidence: json.RawMessage(`{}`),
		},
	}
	result, replayed, err := f.s.ExecuteIdentityClaimSubmission(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityClaimSubmission(accepted): %v", err)
	}
	if replayed || result.NormalizerVersion < 1000 || result.Disposition != "accepted" {
		t.Errorf("accepted result = %+v, replayed %t; want a new normalization generation", result, replayed)
	}
	var jobs, pending int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM normalization_jobs
		WHERE identity_operation_id = $1 AND normalizer_version = $2 AND status = 'queued'`,
		result.OperationID, result.NormalizerVersion).Scan(&jobs); err != nil {
		t.Fatalf("count accepted normalization jobs: %v", err)
	}
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM raw_event_normalization_state
		WHERE raw_event_id = $1 AND identity_operation_id = $2 AND pending_version = $3`,
		f.rawEventID, result.OperationID, result.NormalizerVersion).Scan(&pending); err != nil {
		t.Fatalf("count accepted pending state: %v", err)
	}
	if jobs != 1 || pending != 1 {
		t.Errorf("accepted jobs/pending = %d/%d, want 1/1", jobs, pending)
	}
	var assignedClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ia.claim_id FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		f.forge.ID).Scan(&assignedClaim); err != nil {
		t.Fatalf("load accepted assignment: %v", err)
	}
	if assignedClaim != result.ClaimID {
		t.Errorf("assigned claim = %s, want new claim %s", assignedClaim, result.ClaimID)
	}
	second, replayed, err := f.s.ExecuteIdentityClaimSubmission(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityClaimSubmission(accepted replay): %v", err)
	}
	if !replayed || second.ClaimID != result.ClaimID {
		t.Errorf("accepted replay = %+v, %t; want the original claim", second, replayed)
	}
	claim, found, err := f.s.ClaimIdentityNormalizationJob(t.Context(), "accepted-worker", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob(accepted) = found %t, err %v", found, err)
	}
	if err := f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(accepted): %v", err)
	}
	var currentClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ep.identity_claim_id FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ne.normalizer_version = $2
		  AND ep.person_id = $3 AND ep.role = 'author'`,
		f.rawEventID, result.NormalizerVersion, f.person.ID).Scan(&currentClaim); err != nil {
		t.Fatalf("load accepted current link: %v", err)
	}
	if currentClaim != result.ClaimID {
		t.Errorf("current identity claim = %s, want accepted claim %s", currentClaim, result.ClaimID)
	}
	var pendingAfter int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM raw_event_normalization_state
		WHERE raw_event_id = $1 AND pending_version IS NOT NULL`, f.rawEventID).Scan(&pendingAfter); err != nil {
		t.Fatalf("count pending state after accepted completion: %v", err)
	}
	if pendingAfter != 0 {
		t.Errorf("pending generations after accepted completion = %d, want 0", pendingAfter)
	}
}

func TestStoreExecuteIdentityClaimSubmissionAcceptedRequiresReview(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	_, _, err := f.s.ExecuteIdentityClaimSubmission(t.Context(), IdentityClaimSubmissionInput{
		Operation: IdentityOperationInput{IdempotencyKey: "accepted-review-1"},
		Claim: IdentityClaimInput{
			IdentityKey: IdentityKey{Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &f.forge.ID},
			PersonID:    f.person.ID, Method: "manual", Disposition: "accepted", Evidence: json.RawMessage(`{}`),
		},
	})
	if err == nil {
		t.Fatal("ExecuteIdentityClaimSubmission(accepted without reviewer) error = nil, want review error")
	}
}
