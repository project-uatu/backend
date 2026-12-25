// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"

	"github.com/project-uatu/backend/internal/event"
)

func TestStore_collectionJobIdempotencyMatchesExplicitRequest(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	person, err := s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	forge, err := s.CreateForgeInstance(ctx, "forge", "https://forge.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	base := CollectionJobInput{
		PersonID: person.ID, ForgeInstanceID: forge.ID, SourceKey: "forge",
		ScanMode: "backfill", OnboardingLogin: "octocat", IdempotencyKey: "explicit-request",
		Window: event.Window{
			From: time.Date(2024, 1, 1, 0, 0, 0, 123456789, time.UTC),
			To:   time.Date(2024, 2, 1, 0, 0, 0, 987654321, time.UTC),
		},
	}
	first, err := s.EnqueueCollectionJob(ctx, base)
	if err != nil {
		t.Fatalf("EnqueueCollectionJob(first): %v", err)
	}

	tests := []struct {
		name   string
		change func(*CollectionJobInput)
	}{
		{name: "scan mode", change: func(input *CollectionJobInput) { input.ScanMode = "incremental" }},
		{name: "onboarding login", change: func(input *CollectionJobInput) { input.OnboardingLogin = "different" }},
		{name: "window start", change: func(input *CollectionJobInput) {
			input.Window.From = input.Window.From.Add(-time.Hour)
		}},
		{name: "window end", change: func(input *CollectionJobInput) {
			input.Window.To = input.Window.To.Add(time.Hour)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			changed := base
			tt.change(&changed)
			if _, err := s.EnqueueCollectionJob(ctx, changed); !errors.Is(err, ErrIdempotencyConflict) {
				t.Errorf("EnqueueCollectionJob(changed %s) error = %v, want ErrIdempotencyConflict", tt.name, err)
			}
		})
	}

	exact := base
	exact.DueAt = first.DueAt.Add(time.Hour)
	exact.MaxAttempts = first.MaxAttempts + 1
	repeated, err := s.EnqueueCollectionJob(ctx, exact)
	if err != nil {
		t.Fatalf("EnqueueCollectionJob(exact retry): %v", err)
	}
	if repeated.ID != first.ID {
		t.Errorf("EnqueueCollectionJob(exact retry) ID = %s, want %s", repeated.ID, first.ID)
	}
	if !repeated.DueAt.Equal(first.DueAt) || repeated.MaxAttempts != first.MaxAttempts {
		t.Errorf("exact retry operational defaults = due %s, attempts %d; want original %s, %d",
			repeated.DueAt, repeated.MaxAttempts, first.DueAt, first.MaxAttempts)
	}
}

func TestStore_collectionJobIdempotencyUsesDerivedWindowAndScope(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	person, err := s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	forge, err := s.CreateForgeInstance(ctx, "forge", "https://forge.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	base := CollectionJobInput{
		PersonID: person.ID, ForgeInstanceID: forge.ID, SourceKey: "derived",
		ScanMode: "backfill", IdempotencyKey: "shared-key",
	}
	first, err := s.EnqueueCollectionJob(ctx, base)
	if err != nil {
		t.Fatalf("EnqueueCollectionJob(first): %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	exact := base
	exact.DueAt = first.DueAt.Add(time.Hour)
	exact.MaxAttempts = first.MaxAttempts + 1
	repeated, err := s.EnqueueCollectionJob(ctx, exact)
	if err != nil {
		t.Fatalf("EnqueueCollectionJob(exact retry with derived window): %v", err)
	}
	if repeated.ID != first.ID {
		t.Errorf("derived-window retry ID = %s, want %s", repeated.ID, first.ID)
	}

	otherPerson, err := s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson(other): %v", err)
	}
	otherForge, err := s.CreateForgeInstance(ctx, "other-forge", "https://other.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance(other): %v", err)
	}
	tests := []struct {
		name   string
		change func(*CollectionJobInput)
	}{
		{name: "source", change: func(input *CollectionJobInput) { input.SourceKey = "other-source" }},
		{name: "person", change: func(input *CollectionJobInput) { input.PersonID = otherPerson.ID }},
		{name: "forge", change: func(input *CollectionJobInput) { input.ForgeInstanceID = otherForge.ID }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			changed := base
			tt.change(&changed)
			job, err := s.EnqueueCollectionJob(ctx, changed)
			if err != nil {
				t.Fatalf("EnqueueCollectionJob(same key in different %s): %v", tt.name, err)
			}
			if job.ID == first.ID {
				t.Errorf("same key in different %s returned job %s, want a new job", tt.name, first.ID)
			}
		})
	}
}

func TestStore_enqueueHistoryWithKeyBindsMatchingActiveWork(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	forge := githubForge(t, s)
	createdAt := time.Date(2011, 1, 25, 18, 44, 36, 0, time.UTC)
	tracked, err := s.TrackGitHubAccount(ctx, forge.ID, GitHubAccount{
		AccountID: "42", NodeID: "MDQ6VXNlcjQy", Login: "octocat", AccountCreatedAt: createdAt,
	})
	if err != nil {
		t.Fatalf("TrackGitHubAccount: %v", err)
	}
	active, err := s.EnqueueCollectionJob(ctx, CollectionJobInput{
		PersonID: tracked.PersonID, ForgeInstanceID: forge.ID, SourceKey: SourceGitHubHistory,
		ScanMode: "backfill", Window: event.Window{From: createdAt, To: createdAt.AddDate(1, 0, 0)},
	})
	if err != nil {
		t.Fatalf("EnqueueCollectionJob(active): %v", err)
	}

	const key = "history-fresh"
	bound, err := s.EnqueueHistoryWithKey(ctx, tracked.PersonID, forge.ID, key)
	if err != nil {
		t.Fatalf("EnqueueHistoryWithKey(fresh matching key): %v", err)
	}
	if bound.ID != active.ID {
		t.Errorf("fallback binding job ID = %s, want active job %s", bound.ID, active.ID)
	}
	if got := countRows(t, s, `
		SELECT count(*) FROM job_idempotency_keys
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3 AND idempotency_key = $4`,
		tracked.PersonID, forge.ID, SourceGitHubHistory, key); got != 1 {
		t.Errorf("matching fallback associations = %d, want 1", got)
	}

	time.Sleep(10 * time.Millisecond)
	repeated, err := s.EnqueueHistoryWithKey(ctx, tracked.PersonID, forge.ID, key)
	if err != nil {
		t.Fatalf("EnqueueHistoryWithKey(exact retry): %v", err)
	}
	if repeated.ID != active.ID {
		t.Errorf("history retry job ID = %s, want %s", repeated.ID, active.ID)
	}

	changed, err := s.historyInput(ctx, tracked.PersonID, forge.ID, key)
	if err != nil {
		t.Fatalf("historyInput(changed): %v", err)
	}
	changed.ScanMode = "incremental"
	changed.Window.From = createdAt.Add(-time.Hour)
	if _, err := s.bindIdempotencyKeyToActiveJob(ctx, changed); !errors.Is(err, ErrIdempotencyConflict) {
		t.Errorf("bindIdempotencyKeyToActiveJob(already-bound mismatch) error = %v, want ErrIdempotencyConflict", err)
	}
}

func TestStore_enqueueHistoryWithKeyRejectsMismatchedActiveWork(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	forge := githubForge(t, s)
	createdAt := time.Date(2011, 1, 25, 18, 44, 36, 0, time.UTC)
	tracked, err := s.TrackGitHubAccount(ctx, forge.ID, GitHubAccount{
		AccountID: "42", NodeID: "MDQ6VXNlcjQy", Login: "octocat", AccountCreatedAt: createdAt,
	})
	if err != nil {
		t.Fatalf("TrackGitHubAccount: %v", err)
	}
	if _, err := s.EnqueueCollectionJob(ctx, CollectionJobInput{
		PersonID: tracked.PersonID, ForgeInstanceID: forge.ID, SourceKey: SourceGitHubHistory,
		ScanMode: "incremental", Window: event.Window{From: createdAt.Add(-time.Hour), To: createdAt.AddDate(1, 0, 0)},
	}); err != nil {
		t.Fatalf("EnqueueCollectionJob(active): %v", err)
	}

	const key = "history-mismatch"
	if _, err := s.EnqueueHistoryWithKey(ctx, tracked.PersonID, forge.ID, key); !errors.Is(err, ErrCollectionJobActive) {
		t.Errorf("EnqueueHistoryWithKey(mismatched active work) error = %v, want ErrCollectionJobActive", err)
	}
	if got := countRows(t, s, `
		SELECT count(*) FROM job_idempotency_keys
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3 AND idempotency_key = $4`,
		tracked.PersonID, forge.ID, SourceGitHubHistory, key); got != 0 {
		t.Errorf("mismatched fallback associations = %d, want 0", got)
	}
}
