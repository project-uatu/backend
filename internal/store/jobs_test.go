// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
)

func listJobs(t *testing.T, s *Store, filter APIJobFilter) APIJobPage {
	t.Helper()
	if filter.Limit == 0 {
		filter.Limit = 100
	}
	page, err := s.ListAPIJobs(t.Context(), filter)
	if err != nil {
		t.Fatalf("ListAPIJobs(%+v): %v", filter, err)
	}
	return page
}

func jobSummary(jobs []APIJob) []string {
	summary := make([]string, 0, len(jobs))
	for _, job := range jobs {
		summary = append(summary, job.Source+":"+job.Status)
	}
	return summary
}

func TestStore_ListAPIJobsFollowsOnePersonsCollection(t *testing.T) {
	f := newCommitScanFixture(t)
	ctx := t.Context()
	s := f.s
	person := APIJobFilter{PersonID: f.personID}
	expect := func(step string, want ...string) APIJobPage {
		t.Helper()
		page := listJobs(t, s, person)
		if got := jobSummary(page.Jobs); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: jobs = %v, want %v", step, got, want)
		}
		return page
	}
	makeDue := func() {
		t.Helper()
		if _, err := s.db.Exec(ctx, `
			UPDATE jobs SET retry_at = now() - interval '1 second', rate_limit_reset_at = NULL
			WHERE person_id = $1 AND status = 'queued'`, f.personID); err != nil {
			t.Fatalf("make jobs due: %v", err)
		}
	}

	// Completing history queues the commit scan in the same transaction, so
	// no read finds the person finished in between.
	f.completeHistory(t, "org/a", "org/b")
	page := expect("history done", SourceGitHubCommits+":queued", SourceGitHubHistory+":succeeded")
	if page.Totals["queued"] != 1 || page.Totals["succeeded"] != 1 || page.Totals["running"] != 0 || len(page.Totals) != len(APIJobStatuses) {
		t.Errorf("totals = %v, want one queued, one succeeded and every status present", page.Totals)
	}
	queued := page.Jobs[0]
	if queued.NextAttemptAt != nil || queued.WaitingFor != "" || queued.Progress != nil ||
		queued.Forge != "github.com" || queued.ScanMode != "backfill" {
		t.Errorf("queued commit scan = %+v, want a due backfill on github.com without progress", queued)
	}

	claim := f.claim(t, SourceGitHubCommits)
	if _, err := s.PersistCollectionPage(ctx, claim, event.Page{NextCursor: "repository-1"}, event.FetchReport{
		Progress: &event.Progress{Stage: event.StageCommits, Completed: 1, Total: 2, Counted: true},
	}, true, 1, uuid.Nil); err != nil {
		t.Fatalf("PersistCollectionPage(progress): %v", err)
	}
	page = expect("commit scan running", SourceGitHubCommits+":running", SourceGitHubHistory+":succeeded")
	running := page.Jobs[0]
	if running.Progress == nil || running.Progress.Stage != event.StageCommits || running.Progress.Completed == nil ||
		*running.Progress.Completed != 1 || *running.Progress.Total != 2 {
		t.Errorf("running progress = %+v, want commits 1 of 2", running.Progress)
	}
	if !running.UpdatedAt.After(queued.UpdatedAt) {
		t.Errorf("updated_at = %v after a saved page, want later than %v", running.UpdatedAt, queued.UpdatedAt)
	}
	byID, err := s.APIJobByID(ctx, running.ID)
	if err != nil || byID.Progress == nil || byID.Forge != running.Forge || byID.ScanMode != running.ScanMode {
		t.Errorf("APIJobByID = %+v, %v; want the same fields as the list", byID, err)
	}

	// A stage without counts, as history scans report it.
	claim.Cursor = "repository-1"
	if _, err := s.PersistCollectionPage(ctx, claim, event.Page{NextCursor: "repository-2"}, event.FetchReport{
		Progress: &event.Progress{Stage: event.StageContributions},
	}, true, 1, uuid.Nil); err != nil {
		t.Fatalf("PersistCollectionPage(stage only): %v", err)
	}
	if progress := expect("stage only", SourceGitHubCommits+":running", SourceGitHubHistory+":succeeded").Jobs[0].Progress; progress == nil ||
		progress.Stage != event.StageContributions || progress.Completed != nil || progress.Total != nil {
		t.Errorf("progress = %+v, want a stage without counts", progress)
	}
	// A collector that predates progress advances the cursor and leaves the
	// progress columns alone; the stale progress must not be shown.
	if _, err := s.db.Exec(ctx, `UPDATE jobs SET cursor = 'advanced-by-older-collector' WHERE id = $1`, claim.ID); err != nil {
		t.Fatalf("advance cursor: %v", err)
	}
	if progress := expect("stale progress", SourceGitHubCommits+":running", SourceGitHubHistory+":succeeded").Jobs[0].Progress; progress != nil {
		t.Errorf("progress = %+v for a cursor it does not describe, want none", progress)
	}

	retryAt := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
	if err := s.RetryCollectionJob(ctx, claim, errors.New("rate limited"), retryAt, RetryOptions{RateLimited: true}); err != nil {
		t.Fatalf("RetryCollectionJob(rate limited): %v", err)
	}
	waiting := expect("rate limited", SourceGitHubCommits+":queued", SourceGitHubHistory+":succeeded").Jobs[0]
	if waiting.WaitingFor != "rate_limit" || waiting.NextAttemptAt == nil || !waiting.NextAttemptAt.Equal(retryAt) {
		t.Errorf("waiting job = %+v, want rate_limit until %v", waiting, retryAt)
	}
	// A collector that predates waiting reasons releases the job for a later
	// time; the earlier reason must not be shown for it.
	if _, err := s.db.Exec(ctx, `
		UPDATE jobs SET retry_at = retry_at + interval '1 hour', rate_limit_reset_at = rate_limit_reset_at + interval '1 hour'
		WHERE id = $1`, claim.ID); err != nil {
		t.Fatalf("move retry time: %v", err)
	}
	waiting = expect("stale reason", SourceGitHubCommits+":queued", SourceGitHubHistory+":succeeded").Jobs[0]
	if waiting.WaitingFor != "" || waiting.NextAttemptAt == nil || !waiting.NextAttemptAt.Equal(retryAt.Add(time.Hour)) {
		t.Errorf("waiting job = %+v, want the new time without a reason", waiting)
	}

	makeDue()
	claim = f.claim(t, SourceGitHubCommits)
	if err := s.RetryCollectionJob(ctx, claim, errors.New("upstream failed"), retryAt, RetryOptions{}); err != nil {
		t.Fatalf("RetryCollectionJob: %v", err)
	}
	if waiting = expect("retry", SourceGitHubCommits+":queued", SourceGitHubHistory+":succeeded").Jobs[0]; waiting.WaitingFor != "retry" {
		t.Errorf("waiting job = %+v, want retry", waiting)
	}
	makeDue()
	claim = f.claim(t, SourceGitHubCommits)
	if err := s.DeferCollectionJob(ctx, claim, retryAt); err != nil {
		t.Fatalf("DeferCollectionJob: %v", err)
	}
	if waiting = expect("deferred", SourceGitHubCommits+":queued", SourceGitHubHistory+":succeeded").Jobs[0]; waiting.WaitingFor != "rate_limit" ||
		waiting.NextAttemptAt == nil || !waiting.NextAttemptAt.Equal(retryAt) {
		t.Errorf("waiting job = %+v, want rate_limit until %v", waiting, retryAt)
	}

	makeDue()
	claim = f.claim(t, SourceGitHubCommits)
	if err := s.FailCollectionJob(ctx, claim, "connector returned an invalid page"); err != nil {
		t.Fatalf("FailCollectionJob: %v", err)
	}
	failed := expect("failed", SourceGitHubCommits+":failed", SourceGitHubHistory+":succeeded").Jobs[0]
	if failed.NextAttemptAt != nil || failed.WaitingFor != "" {
		t.Errorf("failed job = %+v, want no waiting state", failed)
	}

	// Consolidating duplicates in an earlier migration could leave a canceled
	// job newer than the active one. The active job must still be listed.
	if _, err := s.db.Exec(ctx, `UPDATE jobs SET status = 'running' WHERE id = $1`, failed.ID); err != nil {
		t.Fatalf("reactivate job: %v", err)
	}
	if _, err := s.db.Exec(ctx, `
		INSERT INTO jobs (id, person_id, forge_instance_id, source_key, status, created_at)
		VALUES (gen_random_uuid(), $1, $2, $3, 'canceled', now() + interval '1 minute')`,
		f.personID, f.forge.ID, SourceGitHubCommits); err != nil {
		t.Fatalf("insert newer canceled job: %v", err)
	}
	if active := expect("older active job", SourceGitHubCommits+":running", SourceGitHubHistory+":succeeded"); active.Jobs[0].ID != failed.ID ||
		active.Totals["running"] != 1 || active.Totals["canceled"] != 0 {
		t.Errorf("jobs = %v with totals %v, want the active job, not the newer canceled one", jobSummary(active.Jobs), active.Totals)
	}
	if _, err := s.db.Exec(ctx, `
		DELETE FROM jobs WHERE person_id = $1 AND status = 'canceled'`, f.personID); err != nil {
		t.Fatalf("remove canceled job: %v", err)
	}
	if _, err := s.db.Exec(ctx, `UPDATE jobs SET status = 'failed' WHERE id = $1`, failed.ID); err != nil {
		t.Fatalf("restore failed job: %v", err)
	}

	// Only the latest job of a source is listed.
	if _, err := s.EnqueueHistory(ctx, f.personID, f.forge.ID); err != nil {
		t.Fatalf("EnqueueHistory(again): %v", err)
	}
	page = expect("new history job", SourceGitHubHistory+":queued", SourceGitHubCommits+":failed")
	if page.Totals["succeeded"] != 0 || page.Totals["queued"] != 1 || page.Totals["failed"] != 1 {
		t.Errorf("totals = %v, want the older history job left out", page.Totals)
	}
	if only := listJobs(t, s, APIJobFilter{PersonID: f.personID, Status: "failed"}); len(only.Jobs) != 1 ||
		only.Jobs[0].Status != "failed" || only.Totals["queued"] != 1 {
		t.Errorf("failed filter = %v with totals %v, want the failed job and unfiltered totals", jobSummary(only.Jobs), only.Totals)
	}
	if none := listJobs(t, s, APIJobFilter{PersonID: uuid.New()}); len(none.Jobs) != 0 || none.HasMore || none.Totals["queued"] != 0 {
		t.Errorf("unknown person = %+v, want no jobs and zero totals", none)
	}
}

func TestStore_ListAPIJobsPagesTheOrganization(t *testing.T) {
	f := newCommitScanFixture(t)
	ctx := t.Context()
	fixtures := []commitScanFixture{f}
	for account := 43; account <= 45; account++ {
		tracked, err := f.s.TrackGitHubAccount(ctx, f.forge.ID, GitHubAccount{
			AccountID: fmt.Sprint(account), NodeID: fmt.Sprintf("node-%d", account), Login: fmt.Sprintf("user-%d", account),
			AccountCreatedAt: time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC),
		})
		if err != nil {
			t.Fatalf("TrackGitHubAccount: %v", err)
		}
		fixtures = append(fixtures, commitScanFixture{s: f.s, forge: f.forge, personID: tracked.PersonID})
	}
	for _, fixture := range fixtures {
		fixture.completeHistory(t, "org/a")
	}

	all := listJobs(t, f.s, APIJobFilter{})
	if len(all.Jobs) != 8 || all.HasMore || all.Totals["queued"] != 4 || all.Totals["succeeded"] != 4 {
		t.Fatalf("organization list = %v with totals %v, want 4 queued then 4 succeeded", jobSummary(all.Jobs), all.Totals)
	}
	for i, job := range all.Jobs {
		if want := map[bool]string{true: "queued", false: "succeeded"}[i < 4]; job.Status != want {
			t.Errorf("job %d = %s, want %s first for active work", i, job.Status, want)
		}
		if i > 0 && all.Jobs[i-1].Status == job.Status && all.Jobs[i-1].UpdatedAt.Before(job.UpdatedAt) {
			t.Errorf("job %d was updated after job %d, want newest first within a status", i, i-1)
		}
	}

	var paged []uuid.UUID
	filter := APIJobFilter{Limit: 3}
	for range 4 {
		page := listJobs(t, f.s, filter)
		for _, job := range page.Jobs {
			paged = append(paged, job.ID)
		}
		if !page.HasMore {
			break
		}
		last := page.Jobs[len(page.Jobs)-1]
		filter.After = &APIJobCursor{Rank: APIJobRank(last.Status), UpdatedAt: last.UpdatedAt, ID: last.ID}
	}
	if len(paged) != len(all.Jobs) {
		t.Fatalf("paged jobs = %d, want %d", len(paged), len(all.Jobs))
	}
	for i, job := range all.Jobs {
		if paged[i] != job.ID {
			t.Errorf("paged job %d = %s, want %s as in the unpaged list", i, paged[i], job.ID)
		}
	}

	queued := listJobs(t, f.s, APIJobFilter{Status: "queued", Limit: 2})
	if len(queued.Jobs) != 2 || !queued.HasMore || queued.Totals["succeeded"] != 4 {
		t.Errorf("queued filter = %v, more %t, totals %v; want 2 of 4 and unfiltered totals", jobSummary(queued.Jobs), queued.HasMore, queued.Totals)
	}
	if _, err := f.s.ListAPIJobs(ctx, APIJobFilter{Limit: 101}); err == nil {
		t.Error("ListAPIJobs accepted a limit above 100")
	}
	if _, err := f.s.ListAPIJobs(ctx, APIJobFilter{Limit: 10, Status: "waiting"}); err == nil {
		t.Error("ListAPIJobs accepted an unknown status")
	}
}
