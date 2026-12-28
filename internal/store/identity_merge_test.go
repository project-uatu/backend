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

func addMergeAccount(t *testing.T, s *Store, forge ForgeInstance, person Person, accountID, login string) {
	t.Helper()
	_, err := s.db.Exec(t.Context(), `
		INSERT INTO source_accounts
			(forge_instance_id, person_id, account_id, node_id, login, account_created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		forge.ID, person.ID, accountID, "node-"+accountID, login, time.Date(2011, 1, 25, 18, 44, 36, 0, time.UTC))
	if err != nil {
		t.Fatalf("insert merge source account: %v", err)
	}
}

func TestStoreExecuteIdentityMergeCrossForge(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	addMergeAccount(t, f.s, f.forge, f.person, "42", "octocat")
	target, err := f.s.CreatePerson(t.Context(), nil)
	if err != nil {
		t.Fatalf("CreatePerson(target): %v", err)
	}
	gitlab, err := f.s.CreateForgeInstance(t.Context(), "gitlab", "https://gitlab.com")
	if err != nil {
		t.Fatalf("CreateForgeInstance(gitlab): %v", err)
	}
	addMergeAccount(t, f.s, gitlab, target, "43", "target-login")
	if _, err := f.s.ClaimIdentity(t.Context(), IdentityClaimInput{
		IdentityKey: IdentityKey{Kind: "login", Value: "target-login", Normalized: "target-login", ForgeInstanceID: &gitlab.ID},
		PersonID:    target.ID, Method: "test", Disposition: "accepted", Evidence: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("ClaimIdentity(target): %v", err)
	}
	input := IdentityMergeInput{
		Operation: IdentityOperationInput{IdempotencyKey: "merge-1"},
		PersonID:  f.person.ID, TargetPersonID: target.ID,
	}
	result, replayed, err := f.s.ExecuteIdentityMerge(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityMerge: %v", err)
	}
	if replayed || result.SourcePersonID != f.person.ID || result.TargetPersonID != target.ID ||
		len(result.ClaimIDs) != 1 || result.NormalizerVersion < 1000 || len(result.CollectionJobIDs) != 2 {
		t.Errorf("merge result = %+v, replayed %t; want claims, generation and two collection jobs", result, replayed)
	}
	var mergedInto *uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `SELECT merged_into FROM persons WHERE id = $1`, f.person.ID).Scan(&mergedInto); err != nil {
		t.Fatalf("load merge source: %v", err)
	}
	if mergedInto == nil || *mergedInto != target.ID {
		t.Errorf("merged_into = %v, want %s", mergedInto, target.ID)
	}
	if _, err := f.s.APIPersonByID(t.Context(), f.person.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("retired source lookup: %v, want ErrNotFound", err)
	}
	if got, err := f.s.APIPersonByID(t.Context(), target.ID); err != nil || got.ID != target.ID {
		t.Errorf("survivor lookup: %+v, %v", got, err)
	}
	for _, search := range []string{"", "octocat"} {
		page, more, err := f.s.ListAPIPersons(t.Context(), search, uuid.Nil, 1)
		if err != nil || more || len(page) != 1 || page[0].ID != target.ID {
			t.Errorf("directory %q: %+v, more=%t, err=%v; want only survivor", search, page, more, err)
		}
	}
	var accountPerson uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT person_id FROM source_accounts WHERE forge_instance_id = $1 AND account_id = '42'`, f.forge.ID).Scan(&accountPerson); err != nil {
		t.Fatalf("load moved source account: %v", err)
	}
	if accountPerson != target.ID {
		t.Errorf("source account person = %s, want target %s", accountPerson, target.ID)
	}
	var assignedPerson, assignedClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ia.person_id, ia.claim_id FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ik.forge_instance_id = $1 AND ik.kind = 'login' AND ik.normalized_value = 'octocat'`,
		f.forge.ID).Scan(&assignedPerson, &assignedClaim); err != nil {
		t.Fatalf("load merge assignment: %v", err)
	}
	if assignedPerson != target.ID || assignedClaim != result.ClaimIDs[0] {
		t.Errorf("merge assignment = %s/%s, want target %s and claim %s", assignedPerson, assignedClaim, target.ID, result.ClaimIDs[0])
	}
	var oldDisposition string
	if err := f.s.db.QueryRow(t.Context(), `SELECT disposition FROM identity_claims WHERE id = $1`, f.claim.ID).Scan(&oldDisposition); err != nil {
		t.Fatalf("load old merge claim: %v", err)
	}
	if oldDisposition != "superseded" {
		t.Errorf("old merge claim disposition = %q, want superseded", oldDisposition)
	}
	var jobs int
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT count(*) FROM jobs WHERE person_id = $1 AND status = 'queued' AND scan_mode = 'backfill'`, target.ID).Scan(&jobs); err != nil {
		t.Fatalf("count merge collection jobs: %v", err)
	}
	if jobs != 2 {
		t.Errorf("merge collection jobs = %d, want 2", jobs)
	}
	second, replayed, err := f.s.ExecuteIdentityMerge(t.Context(), input)
	if err != nil {
		t.Fatalf("ExecuteIdentityMerge(replay): %v", err)
	}
	if !replayed || second.OperationID != result.OperationID || len(second.CollectionJobIDs) != 2 {
		t.Errorf("merge replay = %+v, %t; want original result", second, replayed)
	}

	claim, found, err := f.s.ClaimIdentityNormalizationJob(t.Context(), "merge-worker", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob(merge) = found %t, err %v", found, err)
	}
	if err := f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(merge): %v", err)
	}
	var currentPerson, currentClaim uuid.UUID
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT ep.person_id, ep.identity_claim_id FROM normalized_events ne
		JOIN event_people ep ON ep.normalized_event_id = ne.id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ne.normalizer_version = $2
		  AND ep.role = 'author'`, f.rawEventID, result.NormalizerVersion).Scan(&currentPerson, &currentClaim); err != nil {
		t.Fatalf("load merge current link: %v", err)
	}
	if currentPerson != target.ID || currentClaim != result.ClaimIDs[0] {
		t.Errorf("current merge link = %s/%s, want target %s and claim %s", currentPerson, currentClaim, target.ID, result.ClaimIDs[0])
	}
}

func TestStoreExecuteIdentityMergeRejectsDuplicateState(t *testing.T) {
	t.Run("duplicate forge account", func(t *testing.T) {
		f := newIdentityNormalizationFixture(t)
		addMergeAccount(t, f.s, f.forge, f.person, "42", "octocat")
		target, err := f.s.CreatePerson(t.Context(), nil)
		if err != nil {
			t.Fatalf("CreatePerson(target): %v", err)
		}
		addMergeAccount(t, f.s, f.forge, target, "43", "other-login")
		_, _, err = f.s.ExecuteIdentityMerge(t.Context(), IdentityMergeInput{
			Operation: IdentityOperationInput{IdempotencyKey: "duplicate-forge"}, PersonID: f.person.ID, TargetPersonID: target.ID,
		})
		if !errors.Is(err, ErrIdentityConflict) {
			t.Errorf("ExecuteIdentityMerge error = %v, want ErrIdentityConflict", err)
		}
	})
	t.Run("duplicate aggregate", func(t *testing.T) {
		f := newIdentityNormalizationFixture(t)
		target, err := f.s.CreatePerson(t.Context(), nil)
		if err != nil {
			t.Fatalf("CreatePerson(target): %v", err)
		}
		for _, person := range []Person{f.person, target} {
			if _, err := f.s.db.Exec(t.Context(), `
				INSERT INTO contribution_counts
					(id, person_id, forge_instance_id, activity_date, metric, kind, value)
				VALUES ($1, $2, $3, '2025-01-02', 'commits', 'commits', 1)`,
				uuid.New(), person.ID, f.forge.ID); err != nil {
				t.Fatalf("insert contribution count: %v", err)
			}
		}
		_, _, err = f.s.ExecuteIdentityMerge(t.Context(), IdentityMergeInput{
			Operation: IdentityOperationInput{IdempotencyKey: "duplicate-aggregate"}, PersonID: f.person.ID, TargetPersonID: target.ID,
		})
		if !errors.Is(err, ErrIdentityConflict) {
			t.Errorf("ExecuteIdentityMerge error = %v, want ErrIdentityConflict", err)
		}
	})
	t.Run("missing target", func(t *testing.T) {
		f := newIdentityNormalizationFixture(t)
		_, _, err := f.s.ExecuteIdentityMerge(t.Context(), IdentityMergeInput{
			Operation: IdentityOperationInput{IdempotencyKey: "missing-target"}, PersonID: f.person.ID, TargetPersonID: uuid.New(),
		})
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("ExecuteIdentityMerge error = %v, want ErrNotFound", err)
		}
	})
}
