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

// Compare the accepted job-wide budget with a hypothetical reset on every
// persisted page. Only the simulated runner changes; connector policy is shared.
func TestCommitConnector_retryCost(t *testing.T) {
	for _, tt := range []struct {
		name            string
		restore, outage bool
		requests, gaps  int
	}{
		{"job budget", false, false, 27, 6},
		{"restore on progress", true, false, 29, 5},
		{"outage", false, true, 12, 0},
		{"outage with restore", true, true, 14, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Five persistent failures followed by a repository that would
			// recover on its third listing. An outage also fails the probe.
			var lastListings, calls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if strings.HasSuffix(r.URL.Path, "/commits") {
					if r.URL.Path == "/repos/org/f/commits" {
						lastListings++
						if lastListings == 3 {
							_, _ = w.Write([]byte(`[]`))
							return
						}
					}
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if tt.outage && calls > 1 {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				_, _ = w.Write([]byte(`{"id":7,"visibility":"public","full_name":"` + strings.TrimPrefix(r.URL.Path, "/repos/") + `"}`))
			}))
			defer server.Close()
			client := NewClient("", server.Client())
			client.baseURL = server.URL
			connector, err := NewCommitConnector(client, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			request := event.PageRequest{
				ForgeInstanceID: uuid.New(), Source: CommitSource, PageSize: 100, CurrentLogin: "jane",
				KnownRepositories: []string{"org/a", "org/b", "org/c", "org/d", "org/e", "org/f"},
				Window:            event.Window{From: start, To: start.Add(24 * time.Hour)},
			}
			var retries, gaps int
			for range 50 {
				request.LastAttempt = retries == 9
				page, report, err := connector.FetchPage(t.Context(), request)
				gaps += len(report.Gaps)
				if err != nil {
					if request.LastAttempt {
						if !tt.outage {
							t.Fatal(err)
						}
						break
					}
					retries++
					request.CursorFailedFetches++
					if report.ServerFailure {
						request.CursorFailures++
					}
					continue
				}
				if page.Done {
					if tt.outage {
						t.Fatal("outage completed the scan")
					}
					break
				}
				request.Cursor = page.NextCursor
				request.CursorFailures, request.CursorFailedFetches = 0, 0
				if tt.restore {
					retries = 0
				}
			}
			if calls != tt.requests || gaps != tt.gaps {
				t.Errorf("requests/gaps = %d/%d, want %d/%d", calls, gaps, tt.requests, tt.gaps)
			}
		})
	}
}

func TestCommitConnector_persistentServerFailures(t *testing.T) {
	tests := []struct {
		name           string
		failLongerThan time.Duration // the bad repository fails for longer ranges; zero fails always
		outage         bool          // the repository itself fails too, after verification
		outageAfter    int           // metadata requests answered before the outage; default 1
		outageStatus   int           // status of the repository during the outage; default 502
		retryAfter     bool          // the failing listing asks for a pause
		wantProbes     int
		becomesPrivate bool // the repository turns private after verification
		windowDays     int  // length of the scan window; default one year
		maxRetries     int  // retries the job has left for server failures
		wantErr        bool
		wantBadCommits int
		wantGap        string
	}{
		{name: "last attempt narrows instead of failing the job", maxRetries: commit.FailureRetries - 1,
			wantGap: commit.ServerFailureGapReason},
		{name: "forge outage writes no gap", outage: true, maxRetries: 9,
			wantErr: true, wantProbes: 1},
		{name: "requested pause is honoured without a probe", retryAfter: true,
			maxRetries: 5, wantErr: true},
		{name: "repository removed while its listing fails", outage: true, outageStatus: http.StatusNotFound,
			maxRetries: 9, wantGap: "repository is unavailable"},
		{name: "repository made private while its listing fails", becomesPrivate: true,
			maxRetries: 9, wantGap: "repository is unavailable"},
		{name: "hundred-day window leaves the job an attempt", windowDays: 100, maxRetries: 9,
			wantGap: commit.ServerFailureGapReason},
		{name: "forge outage during narrowing writes no gap", outage: true, outageAfter: 2,
			maxRetries: 9, wantErr: true, wantProbes: 2},
		{name: "always failing repository does not block the next", maxRetries: 9,
			wantGap: commit.ServerFailureGapReason},
		{name: "shorter ranges are read", failLongerThan: 100 * 24 * time.Hour,
			maxRetries: 9, wantBadCommits: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var metadataRequests, upstreamRequests int
			readRanges := map[string]map[string]bool{} // author filter -> ranges read from the failing repository
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upstreamRequests++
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
					if tt.becomesPrivate && metadataRequests > 1 {
						_, _ = w.Write([]byte(`{"id":7,"full_name":"bad/repo","private":true,"visibility":"private"}`))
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
					author := r.URL.Query().Get("author")
					if readRanges[author] == nil {
						readRanges[author] = map[string]bool{}
					}
					readRanges[author][r.URL.Query().Get("since")] = true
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
			if tt.windowDays != 0 {
				request.Window.To = request.Window.From.AddDate(0, 0, tt.windowDays)
			}
			var events []event.RawEvent
			var gaps []event.Gap
			var skips []event.RepositorySkip
			var fetchErr error
			var fetches, failures, failedFetches, retries int
			for range 200 {
				// Like the runner: a server failure is retried at the same cursor
				// and counted; the count lapses once a page succeeds.
				request.CursorFailures, request.CursorFailedFetches = failures, failedFetches
				request.LastAttempt = retries == tt.maxRetries
				fetches++
				page, report, err := connector.FetchPage(t.Context(), request)
				gaps = append(gaps, report.Gaps...)
				skips = append(skips, report.Skips...)
				if fetchErr = err; err != nil {
					if !report.ServerFailure || retries == tt.maxRetries {
						break
					}
					retries++
					failures++
					failedFetches++
					continue
				}
				failures, failedFetches = 0, 0
				events = append(events, page.Events...)
				if page.Done {
					break
				}
				request.Cursor = page.NextCursor
			}
			if upstreamRequests != fetches {
				t.Errorf("upstream requests = %d for %d pages, want one reserved request per page", upstreamRequests, fetches)
			}
			if tt.wantErr {
				if fetchErr == nil || len(gaps) != 0 {
					t.Fatalf("error = %v, gaps = %+v; want the failure returned for a retry and no gap", fetchErr, gaps)
				}
				// The first metadata request verifies the repository.
				if probes := metadataRequests - 1; probes != tt.wantProbes {
					t.Errorf("repository checks = %d, want %d", probes, tt.wantProbes)
				}
				return
			}
			if fetchErr != nil {
				t.Fatalf("FetchPage() error = %v", fetchErr)
			}
			if want := min(tt.maxRetries, commit.FailureRetries); retries < want {
				t.Errorf("retries = %d, want at least %d before the repository is narrowed or skipped", retries, want)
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
			wantStatus := cmp.Or(tt.outageStatus, http.StatusInternalServerError)
			if tt.becomesPrivate {
				wantStatus = 0 // the repository answered, so there is no failing status to log
			}
			if len(skips) == 0 || skips[0].Repository != "bad/repo" || skips[0].Status != wantStatus {
				t.Errorf("skips = %+v, want the failing repository and status for the operator log", skips)
			}
			if tt.wantBadCommits > 0 {
				if len(readRanges) != 2 {
					t.Errorf("author filters used = %d, want 2", len(readRanges))
				}
				for author, ranges := range readRanges {
					if len(ranges) != tt.wantBadCommits {
						t.Errorf("author filter %q read %d ranges, want every one of the %d", author, len(ranges), tt.wantBadCommits)
					}
				}
			}
			if strings.Contains(request.Cursor, "bad/repo") {
				t.Errorf("cursor %s names the repository", request.Cursor)
			}
		})
	}
}
