// SPDX-License-Identifier: Apache-2.0

package store

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
)

func completeCommitScanWithReport(t *testing.T, f commitScanFixture, report event.FetchReport) JobClaim {
	t.Helper()
	claim := f.claim(t, SourceGitHubCommits)
	if _, err := f.s.PersistCollectionPage(t.Context(), claim, event.Page{Done: true},
		report, true, 2, uuid.Nil); err != nil {
		t.Fatalf("PersistCollectionPage(commit): %v", err)
	}
	return claim
}

func queuedCommitScanMode(t *testing.T, f commitScanFixture) string {
	t.Helper()
	var mode string
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT scan_mode FROM jobs
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = $3 AND status = 'queued'`,
		f.personID, f.forge.ID, SourceGitHubCommits).Scan(&mode); err != nil {
		t.Fatalf("load queued commit job: %v", err)
	}
	return mode
}

func commitRepositoryWatermark(t *testing.T, f commitScanFixture, repository string) *time.Time {
	t.Helper()
	var through *time.Time
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT commit_scanned_through FROM known_repositories
		WHERE person_id = $1 AND forge_instance_id = $2 AND repository = $3`,
		f.personID, f.forge.ID, repository).Scan(&through); err != nil {
		t.Fatalf("load commit watermark for %s: %v", repository, err)
	}
	return through
}

func TestStore_commitGapDeterminesRepositoryProgressAndNextScan(t *testing.T) {
	boundary := event.Gap{
		From:   time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		To:     time.Date(2020, 2, 1, 0, 0, 0, 0, time.UTC),
		Reason: "permanent source limit", Boundary: true,
	}
	retryable := event.Gap{
		From:   time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC),
		To:     time.Date(2021, 2, 1, 0, 0, 0, 0, time.UTC),
		Reason: "temporary source failure",
	}
	tests := []struct {
		name          string
		gaps          []event.Gap
		traversed     []string
		wantWatermark bool
		wantMode      string
	}{
		{name: "boundary gap allows incremental", gaps: []event.Gap{boundary},
			traversed: []string{"org/a"}, wantWatermark: true, wantMode: "incremental"},
		{name: "retryable gap keeps backfill", gaps: []event.Gap{retryable},
			traversed: []string{"org/a"}, wantMode: "backfill"},
		{name: "mixed gaps keep backfill", gaps: []event.Gap{boundary, retryable},
			traversed: []string{"org/a"}, wantMode: "backfill"},
		{name: "no traversed repositories keeps backfill", gaps: []event.Gap{boundary},
			traversed: []string{}, wantMode: "backfill"},
		{name: "older connector without traversed report keeps backfill", gaps: []event.Gap{boundary},
			traversed: nil, wantMode: "backfill"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newCommitScanFixture(t)
			f.completeHistory(t, "org/a")
			claim := completeCommitScanWithReport(t, f, event.FetchReport{
				Gaps: tt.gaps, TraversedRepositories: tt.traversed,
			})
			through := commitRepositoryWatermark(t, f, "org/a")
			if (through != nil) != tt.wantWatermark {
				t.Errorf("commit_scanned_through = %v, want watermark %t", through, tt.wantWatermark)
			}
			var runStatus string
			if err := f.s.db.QueryRow(t.Context(), `SELECT status FROM sync_runs WHERE id = $1`, claim.SyncRunID).Scan(&runStatus); err != nil {
				t.Fatalf("load sync run: %v", err)
			}
			if runStatus != "partial" {
				t.Errorf("sync run status = %q, want partial while coverage has gaps", runStatus)
			}
			var storedReport string
			if err := f.s.db.QueryRow(t.Context(), `SELECT fetch_report::text FROM sync_runs WHERE id = $1`, claim.SyncRunID).Scan(&storedReport); err != nil {
				t.Fatalf("load stored fetch report: %v", err)
			}
			if strings.Contains(storedReport, "org/a") || strings.Contains(storedReport, "traversed") {
				t.Errorf("stored fetch report contains repository selection: %s", storedReport)
			}
			f.completeHistory(t, "org/a")
			if mode := queuedCommitScanMode(t, f); mode != tt.wantMode {
				t.Errorf("next commit scan mode = %q, want %q", mode, tt.wantMode)
			}
		})
	}
}

func TestStore_commitRepositoryCapDoesNotCauseRepeatedBackfills(t *testing.T) {
	repositories := []string{"org/a", "org/b", "org/c"}
	tests := []struct {
		name     string
		nextCap  int
		wantMode string
	}{
		{name: "unchanged cap", nextCap: 2, wantMode: "incremental"},
		{name: "increased cap backfills newly selected repository", nextCap: 3, wantMode: "backfill"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newCommitScanFixture(t)
			f.s.commitMaxRepos = 2
			f.completeHistory(t, repositories...)
			completeCommitScanWithReport(t, f, event.FetchReport{
				Gaps: []event.Gap{{
					From:   time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
					To:     time.Date(2020, 2, 1, 0, 0, 0, 0, time.UTC),
					Reason: "commit repository limit reached", Boundary: true,
				}},
				TraversedRepositories: []string{"org/a", "org/b"},
			})
			for _, repository := range []string{"org/a", "org/b"} {
				if through := commitRepositoryWatermark(t, f, repository); through == nil {
					t.Errorf("%s has no watermark after its selected scan", repository)
				}
			}
			if through := commitRepositoryWatermark(t, f, "org/c"); through != nil {
				t.Errorf("over-cap repository has watermark %v, want it unscanned", through)
			}
			f.s.commitMaxRepos = tt.nextCap
			f.completeHistory(t, repositories...)
			if mode := queuedCommitScanMode(t, f); mode != tt.wantMode {
				t.Errorf("next commit scan mode = %q, want %q", mode, tt.wantMode)
			}
		})
	}
}

func TestStore_commitNewRepositoryAfterBoundaryGapBackfills(t *testing.T) {
	f := newCommitScanFixture(t)
	f.completeHistory(t, "org/a")
	completeCommitScanWithReport(t, f, event.FetchReport{
		Gaps: []event.Gap{{
			From:   time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
			To:     time.Date(2020, 2, 1, 0, 0, 0, 0, time.UTC),
			Reason: "permanent source limit", Boundary: true,
		}},
		TraversedRepositories: []string{"org/a"},
	})
	f.completeHistory(t, "org/a", "org/b")
	if mode := queuedCommitScanMode(t, f); mode != "backfill" {
		t.Errorf("next commit scan mode = %q, want backfill for a new repository", mode)
	}
}
