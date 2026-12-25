// SPDX-License-Identifier: Apache-2.0

package github

import (
	"cmp"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/commit"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func TestCommitConnector_persistentServerFailures(t *testing.T) {
	tests := []struct {
		name           string
		failLongerThan time.Duration // the bad repository fails for longer ranges; zero fails always
		outage         bool          // the repository itself fails too, after verification
		outageAfter    int           // metadata requests answered before the outage; default 1
		outageStatus   int           // status of the repository during the outage; default 502
		retryAfter     bool          // the failing listing asks for a pause
		wantProbes     int
		cursorFailures int
		wantErr        bool
		wantBadCommits int
		wantGap        string
	}{
		{name: "retries before narrowing", cursorFailures: commit.FailureRetries - 1, wantErr: true},
		{name: "forge outage writes no gap", outage: true, cursorFailures: commit.FailureRetries,
			wantErr: true, wantProbes: 1},
		{name: "requested pause is honoured without a probe", retryAfter: true,
			cursorFailures: commit.FailureRetries, wantErr: true},
		{name: "repository removed while its listing fails", outage: true, outageStatus: http.StatusNotFound,
			cursorFailures: commit.FailureRetries, wantGap: "repository is unavailable"},
		{name: "forge outage during narrowing writes no gap", outage: true, outageAfter: 2,
			cursorFailures: commit.FailureRetries, wantErr: true, wantProbes: 2},
		{name: "always failing repository does not block the next", cursorFailures: commit.FailureRetries,
			wantGap: commit.ServerFailureGapReason},
		{name: "shorter ranges are read", failLongerThan: 100 * 24 * time.Hour,
			cursorFailures: commit.FailureRetries, wantBadCommits: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var metadataRequests int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				since, _ := time.Parse(time.RFC3339, r.URL.Query().Get("since"))
				until, _ := time.Parse(time.RFC3339, r.URL.Query().Get("until"))
				writeCommit := func(repository string) {
					sha := repository[:3] + since.Format("20060102")
					_, _ = w.Write([]byte(`[{"sha":"` + sha + `","html_url":"https://github.com/` + repository + `/commit/` + sha + `",
						"commit":{"message":"m","author":{"email":"e@example.com","date":"` + since.Format(time.RFC3339) + `"}},
						"author":{"id":42},"parents":[{"sha":"parent"}]}]`))
				}
				switch r.URL.Path {
				case "/repos/bad/repo":
					metadataRequests++
					if tt.outage && metadataRequests > max(tt.outageAfter, 1) {
						http.Error(w, "{}", cmp.Or(tt.outageStatus, http.StatusBadGateway))
						return
					}
					_, _ = w.Write([]byte(`{"id":7,"full_name":"bad/repo","private":false,"visibility":"public"}`))
				case "/repos/bad/repo/commits":
					if tt.retryAfter {
						w.Header().Set("Retry-After", "60")
						http.Error(w, "{}", http.StatusServiceUnavailable)
						return
					}
					if tt.failLongerThan == 0 || until.Sub(since) > tt.failLongerThan {
						http.Error(w, "{}", http.StatusInternalServerError)
						return
					}
					writeCommit("bad/repo")
				case "/repos/good/repo":
					_, _ = w.Write([]byte(`{"id":8,"full_name":"good/repo","private":false,"visibility":"public"}`))
				case "/repos/good/repo/commits":
					writeCommit("good/repo")
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			client := NewClient("", server.Client())
			client.baseURL = server.URL
			connector, err := NewCommitConnector(client, 5, 20)
			if err != nil {
				t.Fatal(err)
			}
			forgeID := uuid.New()
			request := event.PageRequest{
				ForgeInstanceID: forgeID, Source: CommitSource, PageSize: 100,
				CurrentLogin: "jane", KnownRepositories: []string{"bad/repo", "good/repo"},
				IdentityKeys: []event.ActorKey{{
					IdentityKey: identity.Key{Kind: identity.KindAccountID, Value: "42"}, ForgeInstanceID: &forgeID,
				}},
				Window: event.Window{
					From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
					To:   time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
				},
			}
			var events []event.RawEvent
			var gaps []event.Gap
			var skips []event.RepositorySkip
			var fetchErr error
			var failed event.FetchReport
			for range 100 {
				// The runner reports earlier failures only for the cursor they happened at.
				request.CursorFailures = 0
				if strings.Contains(request.Cursor, `"verified":true`) && !strings.Contains(request.Cursor, `"ranges"`) {
					request.CursorFailures = tt.cursorFailures
				}
				page, report, err := connector.FetchPage(t.Context(), request)
				gaps = append(gaps, report.Gaps...)
				skips = append(skips, report.Skips...)
				if err != nil {
					fetchErr, failed = err, report
					break
				}
				events = append(events, page.Events...)
				if page.Done {
					break
				}
				request.Cursor = page.NextCursor
			}
			if tt.wantErr {
				if fetchErr == nil || len(gaps) != 0 {
					t.Fatalf("error = %v, gaps = %+v; want the failure returned for a retry and no gap", fetchErr, gaps)
				}
				// The first metadata request verifies the repository; the runner counts the listing.
				if probes := metadataRequests - 1; probes != tt.wantProbes || failed.Requests != min(tt.wantProbes, 1) {
					t.Errorf("probes = %d, extra requests on the failed page = %d; want %d and %d",
						probes, failed.Requests, tt.wantProbes, min(tt.wantProbes, 1))
				}
				return
			}
			if fetchErr != nil {
				t.Fatalf("FetchPage() error = %v", fetchErr)
			}
			var bad, good int
			seen := map[string]bool{} // each author filter returns the same commits
			for _, raw := range events {
				if seen[raw.ExternalID] {
					continue
				}
				seen[raw.ExternalID] = true
				if strings.Contains(string(raw.Payload), "bad/repo") {
					bad++
				} else {
					good++
				}
			}
			if bad != tt.wantBadCommits || good != 1 {
				t.Errorf("commits = %d from the failing repository and %d from the next, want %d and 1", bad, good, tt.wantBadCommits)
			}
			if (tt.wantGap == "") != (len(gaps) == 0) {
				t.Errorf("gaps = %+v, want reason %q", gaps, tt.wantGap)
			}
			var found bool
			for _, gap := range gaps {
				found = found || gap.Reason == tt.wantGap
				if strings.Contains(gap.Reason, "bad/repo") || !gap.Boundary {
					t.Errorf("gap = %+v, want a boundary gap that does not name the repository", gap)
				}
			}
			if tt.wantGap != "" && !found {
				t.Errorf("gaps = %+v, want one with reason %q", gaps, tt.wantGap)
			}
			if len(skips) == 0 || skips[0].Repository != "bad/repo" || skips[0].Status != cmp.Or(tt.outageStatus, http.StatusInternalServerError) {
				t.Errorf("skips = %+v, want the failing repository and status for the operator log", skips)
			}
			if strings.Contains(request.Cursor, "bad/repo") {
				t.Errorf("cursor %s names the repository", request.Cursor)
			}
		})
	}
}
