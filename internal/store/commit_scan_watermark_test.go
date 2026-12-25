// SPDX-License-Identifier: Apache-2.0

package store

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
)

func TestStore_commitIncrementalDoesNotCoverNewlySelectedRepository(t *testing.T) {
	f := newCommitScanFixture(t)
	f.s.commitMaxRepos = 1
	repositories := []string{"org/a", "org/b"}
	f.completeHistory(t, repositories...)
	completeCommitScanWithReport(t, f, event.FetchReport{
		Gaps: []event.Gap{{
			From:   time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
			To:     time.Date(2020, 2, 1, 0, 0, 0, 0, time.UTC),
			Reason: "commit repository limit reached", Boundary: true,
		}},
		TraversedRepositories: []string{"org/a"},
	})

	// With the original cap, the next job is incremental. Expand the selection
	// after that job has been queued, so org/b enters without a full backfill.
	f.completeHistory(t, repositories...)
	f.s.commitMaxRepos = 2
	claim := f.claim(t, SourceGitHubCommits)
	if claim.ScanMode != "incremental" {
		t.Fatalf("claimed scan mode = %q, want incremental", claim.ScanMode)
	}
	if _, err := f.s.PersistCollectionPage(t.Context(), claim, event.Page{Done: true},
		event.FetchReport{TraversedRepositories: repositories}, true, 2, uuid.Nil); err != nil {
		t.Fatalf("PersistCollectionPage(incremental): %v", err)
	}
	if through := commitRepositoryWatermark(t, f, "org/b"); through != nil {
		t.Errorf("newly selected repository has watermark %v after an overlap scan, want none", through)
	}

	f.completeHistory(t, repositories...)
	if mode := queuedCommitScanMode(t, f); mode != "backfill" {
		t.Errorf("next commit scan mode = %q, want backfill for the uncovered repository", mode)
	}
}

func TestStore_commitStaleWatermarkRequiresBackfill(t *testing.T) {
	f := newCommitScanFixture(t)
	f.s.commitMaxRepos = 1
	repositories := []string{"org/a", "org/b"}
	f.completeHistory(t, repositories...)
	claim := completeCommitScanWithReport(t, f, event.FetchReport{
		Gaps: []event.Gap{{
			From:   time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
			To:     time.Date(2020, 2, 1, 0, 0, 0, 0, time.UTC),
			Reason: "commit repository limit reached", Boundary: true,
		}},
		TraversedRepositories: []string{"org/a"},
	})

	// Simulate org/b being scanned while org/a is outside the selection, then
	// org/a re-entering with its old watermark after the overlap has elapsed.
	advanced := claim.Window.To.Add(30 * 24 * time.Hour).UTC()
	if _, err := f.s.db.Exec(t.Context(), `
		UPDATE known_repositories SET commit_scanned_through = $3
		WHERE person_id = $1 AND forge_instance_id = $2 AND repository = 'org/b'`,
		f.personID, f.forge.ID, advanced); err != nil {
		t.Fatalf("advance second repository watermark: %v", err)
	}
	if _, err := f.s.db.Exec(t.Context(), `
		UPDATE checkpoints SET completed_through = $3, backfill_complete = true
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $4`,
		f.personID, f.forge.ID, advanced, SourceGitHubCommits); err != nil {
		t.Fatalf("advance commit checkpoint: %v", err)
	}

	f.completeHistory(t, repositories...)
	if mode := queuedCommitScanMode(t, f); mode != "backfill" {
		t.Errorf("next commit scan mode = %q, want backfill for a stale watermark", mode)
	}
}
