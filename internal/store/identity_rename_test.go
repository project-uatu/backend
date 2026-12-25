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

func addRenameSourceAccount(t *testing.T, f identityNormalizationFixture, login string) {
	t.Helper()
	_, err := f.s.db.Exec(t.Context(), `
		INSERT INTO source_accounts
			(forge_instance_id, person_id, account_id, node_id, login, account_created_at)
		VALUES ($1, $2, '42', 'node-42', $3, $4)`,
		f.forge.ID, f.person.ID, login, time.Date(2011, 1, 25, 18, 44, 36, 0, time.UTC))
	if err != nil {
		t.Fatalf("insert source account: %v", err)
	}
}

func TestStoreExecuteIdentityRenamePreservesAliasAndQueuesGeneration(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	addRenameSourceAccount(t, f, "octocat")
	input := IdentityRenameInput{
		Operation: IdentityOperationInput{IdempotencyKey: "rename-1"},
		PersonID:  f.person.ID, ForgeInstanceID: f.forge.ID, AccountID: "42", NewLogin: "new-login",
	}
	result, replayed, err := f.s.ExecuteIdentityRename(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityRename: %v", err)
	}
	if replayed || result.OldClaimID == nil || *result.OldClaimID != f.claim.ID ||
		result.AliasClaimID == nil || result.NewClaimID == uuid.Nil || result.NormalizerVersion < 1000 {
		t.Errorf("rename result = %+v, replayed %t; want old, alias and new claims with a generation", result, replayed)
	}
	var login, accountID string
	var personID uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT login, account_id, person_id FROM source_accounts
		WHERE forge_instance_id = $1 AND account_id = '42'`, f.forge.ID).Scan(&login, &accountID, &personID); err != nil {
		t.Fatalf("load renamed source account: %v", err)
	}
	if login != "new-login" || accountID != "42" || personID != f.person.ID {
		t.Errorf("source account = %s/%s/%s, want new-login/42/%s", login, accountID, personID, f.person.ID)
	}
	var oldDisposition, aliasDisposition string
	if err := f.s.db.QueryRow(t.Context(), `SELECT disposition FROM identity_claims WHERE id = $1`, f.claim.ID).Scan(&oldDisposition); err != nil {
		t.Fatalf("load old claim: %v", err)
	}
	if err := f.s.db.QueryRow(t.Context(), `SELECT disposition FROM identity_claims WHERE id = $1`, *result.AliasClaimID).Scan(&aliasDisposition); err != nil {
		t.Fatalf("load alias claim: %v", err)
	}
	if oldDisposition != "superseded" || aliasDisposition != "accepted" {
		t.Errorf("old/alias dispositions = %s/%s, want superseded/accepted", oldDisposition, aliasDisposition)
	}
	var oldAssignmentClaim, newAssignmentClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ia.claim_id FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		f.forge.ID).Scan(&oldAssignmentClaim); err != nil {
		t.Fatalf("load old assignment: %v", err)
	}
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ia.claim_id FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'new-login'`,
		f.forge.ID).Scan(&newAssignmentClaim); err != nil {
		t.Fatalf("load new assignment: %v", err)
	}
	if oldAssignmentClaim != *result.AliasClaimID || newAssignmentClaim != result.NewClaimID {
		t.Errorf("assignment claims = %s/%s, want alias %s and new %s", oldAssignmentClaim, newAssignmentClaim, *result.AliasClaimID, result.NewClaimID)
	}
	var jobs int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM normalization_jobs WHERE identity_operation_id = $1 AND status = 'queued'`,
		result.OperationID).Scan(&jobs); err != nil {
		t.Fatalf("count rename jobs: %v", err)
	}
	if jobs != 1 {
		t.Errorf("rename jobs = %d, want 1", jobs)
	}
	second, replayed, err := f.s.ExecuteIdentityRename(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityRename(replay): %v", err)
	}
	if !replayed || second.OperationID != result.OperationID || second.NewClaimID != result.NewClaimID {
		t.Errorf("rename replay = %+v, %t; want original result", second, replayed)
	}

	claim, found, err := f.s.ClaimIdentityNormalizationJob(t.Context(), "rename-worker", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob(rename) = found %t, err %v", found, err)
	}
	if err := f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(rename): %v", err)
	}
	var currentClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ep.identity_claim_id FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ne.normalizer_version = $2
		  AND ep.person_id = $3 AND ep.role = 'author'`,
		f.rawEventID, result.NormalizerVersion, f.person.ID).Scan(&currentClaim); err != nil {
		t.Fatalf("load renamed current link: %v", err)
	}
	if currentClaim != *result.AliasClaimID {
		t.Errorf("current identity claim = %s, want preserved alias %s", currentClaim, *result.AliasClaimID)
	}
}

func TestStoreExecuteIdentityRenameRejectsConflicts(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	addRenameSourceAccount(t, f, "octocat")
	other, err := f.s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(other): %v", err)
	}
	if _, err := f.s.ClaimIdentity(t.Context(), IdentityClaimInput{
		IdentityKey: IdentityKey{Kind: "login", Value: "taken", Normalized: "taken", ForgeInstanceID: &f.forge.ID},
		PersonID:    other.ID, Method: "test", Disposition: "accepted", Evidence: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("ClaimIdentity(taken): %v", err)
	}
	tests := []struct {
		name      string
		personID  uuid.UUID
		accountID string
		login     string
		want      error
	}{
		{name: "missing account", personID: f.person.ID, accountID: "999", login: "new-login", want: ErrNotFound},
		{name: "unchanged login", personID: f.person.ID, accountID: "42", login: "octocat", want: ErrIdentityConflict},
		{name: "new login assigned elsewhere", personID: f.person.ID, accountID: "42", login: "taken", want: ErrIdentityConflict},
		{name: "account belongs to another person", personID: other.ID, accountID: "42", login: "new-login", want: ErrIdentityConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := f.s.ExecuteIdentityRename(t.Context(), IdentityRenameInput{
				Operation: IdentityOperationInput{IdempotencyKey: tt.name},
				PersonID:  tt.personID, ForgeInstanceID: f.forge.ID, AccountID: tt.accountID, NewLogin: tt.login,
			})
			if !errors.Is(err, tt.want) {
				t.Errorf("ExecuteIdentityRename error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestStoreRenameAliasSurvivesAccountTracking(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	addRenameSourceAccount(t, f, "octocat")
	result, _, err := f.s.ExecuteIdentityRename(t.Context(), IdentityRenameInput{
		Operation: IdentityOperationInput{IdempotencyKey: "rename-track"},
		PersonID:  f.person.ID, ForgeInstanceID: f.forge.ID, AccountID: "42", NewLogin: "new-login",
	})
	if err != nil {
		t.Fatalf("ExecuteIdentityRename: %v", err)
	}
	if _, err := f.s.TrackGitHubAccountForPerson(t.Context(), f.person.ID, f.forge.ID, SourceAccount{
		AccountID: "42", NodeID: "node-42", Login: "new-login",
		AccountCreatedAt: time.Date(2011, 1, 25, 18, 44, 36, 0, time.UTC),
	}); err != nil {
		t.Fatalf("TrackGitHubAccountForPerson: %v", err)
	}
	var assignments int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		f.forge.ID).Scan(&assignments); err != nil {
		t.Fatalf("count old aliases: %v", err)
	}
	if assignments != 1 {
		t.Errorf("old login assignments after tracking = %d, want 1", assignments)
	}
	if result.AliasClaimID == nil {
		t.Fatal("rename did not return an alias claim")
	}
}
