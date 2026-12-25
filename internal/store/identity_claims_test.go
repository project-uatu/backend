// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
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

func TestStoreExecuteIdentityClaimSubmissionRejectsAcceptedClaims(t *testing.T) {
	s := testStore(t)
	person, err := s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	forge := githubForge(t, s)
	_, _, err = s.ExecuteIdentityClaimSubmission(t.Context(), IdentityClaimSubmissionInput{
		Operation: IdentityOperationInput{IdempotencyKey: "accepted-1", Request: json.RawMessage(`{}`)},
		Claim: IdentityClaimInput{
			IdentityKey: IdentityKey{Kind: "login", Value: "octocat", Normalized: "octocat", ForgeInstanceID: &forge.ID},
			PersonID:    person.ID, Method: "api_claim", Disposition: "accepted", Evidence: json.RawMessage(`{}`),
		},
	})
	if err == nil {
		t.Fatal("ExecuteIdentityClaimSubmission(accepted) error = nil, want scope error")
	}
}
