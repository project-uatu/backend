// SPDX-License-Identifier: Apache-2.0

package github

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func TestClient_ResolveAccount(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/users/octocat" {
			t.Errorf("request path = %q, want /users/octocat", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("Authorization = %q, want configured bearer token", r.Header.Get("Authorization"))
		}
		_, _ = w.Write([]byte(`{"id":42,"node_id":"MDQ6VXNlcjQy","login":"octocat","created_at":"2011-01-25T18:44:36Z"}`))
	}))
	defer server.Close()

	client := NewClient("test-token", server.Client())
	client.baseURL = server.URL
	account, report, err := client.ResolveAccount(t.Context(), "octocat")
	if err != nil {
		t.Fatalf("ResolveAccount: %v", err)
	}
	if account.ID != "42" || account.NodeID != "MDQ6VXNlcjQy" || account.Login != "octocat" {
		t.Errorf("ResolveAccount = %+v, want stable account identifiers", account)
	}
	if report.RateLimitBucket != "github/core" {
		t.Errorf("ResolveAccount report bucket = %q, want github/core", report.RateLimitBucket)
	}
}

func TestHistoryConnector_resolvesLoginBeforeBackfill(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != http.MethodGet || r.URL.Path != "/users/octocat" {
			t.Errorf("initial account request = %s %s, want GET /users/octocat", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"id":42,"node_id":"MDQ6VXNlcjQy","login":"octocat","created_at":"2011-01-25T18:44:36Z"}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	forgeID := uuid.New()
	request := event.PageRequest{
		ForgeInstanceID: forgeID,
		Source:          historySource,
		ScanMode:        "backfill",
		PageSize:        100,
		IdentityKeys: []event.ActorKey{{
			IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "octocat"},
			ForgeInstanceID: &forgeID,
		}},
		Window: event.Window{To: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	if got := connector.QuotaBucketFor(request); got != "github/core" {
		t.Fatalf("QuotaBucketFor(login-only request) = %q, want github/core", got)
	}
	page, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(login-only request): %v", err)
	}
	if requests != 1 || page.ResolvedAccount == nil || page.ResolvedAccount.AccountID != "42" ||
		page.ResolvedAccount.Login != "octocat" || page.ResolvedAccount.CreatedAt.IsZero() ||
		page.NextCursor == "" || page.Done || len(page.Events) != 0 {
		t.Fatalf("FetchPage(login-only request) = page %+v after %d requests, want one resolved-account page", page, requests)
	}
	if report.RateLimitBucket != "github/core" {
		t.Errorf("resolution report bucket = %q, want github/core", report.RateLimitBucket)
	}
}

func TestHistoryConnector_UsesOnboardingLoginBeforeAssignedAliases(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/users/octocat" {
			t.Errorf("request path = %q, want onboarding login /users/octocat", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"id":42,"node_id":"MDQ6VXNlcjQy","login":"octocat","created_at":"2011-01-25T18:44:36Z"}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	forgeID := uuid.New()
	request := event.PageRequest{
		ForgeInstanceID: forgeID,
		Source:          historySource,
		ScanMode:        "backfill",
		PageSize:        100,
		OnboardingLogin: "octocat",
		IdentityKeys: []event.ActorKey{
			{IdentityKey: identity.Key{Kind: identity.KindLogin, Value: "octocat"}, ForgeInstanceID: &forgeID},
			{IdentityKey: identity.Key{Kind: identity.KindLogin, Value: "zebra"}, ForgeInstanceID: &forgeID},
		},
		Window: event.Window{To: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(onboarding login with aliases): %v", err)
	}
	if page.ResolvedAccount == nil || page.ResolvedAccount.Login != "octocat" {
		t.Errorf("resolved account = %+v, want onboarding account octocat", page.ResolvedAccount)
	}
}

func TestHistoryConnector_UsesStoredLoginWithoutAssignedAlias(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/graphql" {
			t.Errorf("request path = %q, want /graphql", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"data":{"node":{"databaseId":42,"login":"octocat"}}}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	forgeID := uuid.New()
	request := event.PageRequest{
		ForgeInstanceID: forgeID,
		Source:          historySource,
		ScanMode:        "backfill",
		PageSize:        100,
		CurrentLogin:    "octocat",
		AccountNodeID:   "MDQ6VXNlcjQy",
		IdentityKeys: []event.ActorKey{{
			IdentityKey:     identity.Key{Kind: identity.KindAccountID, Value: "42"},
			ForgeInstanceID: &forgeID,
		}},
		Window: event.Window{
			From: time.Date(2011, 1, 25, 0, 0, 0, 0, time.UTC),
			To:   time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		},
	}
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(with stored login): %v", err)
	}
	if page.NextCursor == "" {
		t.Error("FetchPage(with stored login) returned no cursor; want collection to continue")
	}
}

func TestHistoryConnector_SearchPaginatesAndValidatesActor(t *testing.T) {
	var calls int
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		pageNumber := r.URL.Query().Get("page")
		if r.URL.Path != "/search/issues" {
			t.Errorf("request path = %q, want /search/issues", r.URL.Path)
		}
		if !strings.Contains(r.URL.Query().Get("q"), "author:octocat") ||
			!strings.Contains(r.URL.Query().Get("q"), "created:2020-01-01..2020-01-01") {
			t.Errorf("search query = %q, want authored one-day range", r.URL.Query().Get("q"))
		}
		if r.URL.Query().Get("per_page") != "100" {
			t.Errorf("per_page = %q, want 100", r.URL.Query().Get("per_page"))
		}
		switch pageNumber {
		case "1":
			w.Header().Set("Link", `</search/issues?page=2>; rel="next"`)
			_, _ = w.Write([]byte(`{
				"total_count":101,"incomplete_results":false,"items":[
				  {"id":103,"number":3,"title":"mine","html_url":"https://github.com/owner/repo/issues/3",
				   "repository_url":"` + server.URL + `/repos/owner/repo",
				   "created_at":"2020-01-01T12:00:00Z","user":{"id":42},"body":"preserved source field"},
				  {"number":4,"title":"not mine","html_url":"https://github.com/owner/repo/issues/4",
				   "repository_url":"` + server.URL + `/repos/owner/repo",
				   "created_at":"2020-01-01T13:00:00Z","user":{"id":99}}
				]}`))
		case "2":
			_, _ = w.Write([]byte(`{
				"total_count":101,"incomplete_results":false,"items":[
				  {"id":105,"number":5,"title":"second page","html_url":"https://github.com/owner/repo/issues/5",
				   "repository_url":"` + server.URL + `/repos/owner/repo",
				   "created_at":"2020-01-01T14:00:00Z","user":{"id":42}}
				]}`))
		default:
			t.Errorf("search page = %q, want 1 or 2", pageNumber)
			http.Error(w, "unexpected search page", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover","repos":["owner/repo"],
		"tasks":[{"kind":"authored_issue","start":"2020-01-01","end":"2020-01-01","page":1}]
	}`)
	page, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	if calls != 1 || report.RateLimitBucket != "github/search" {
		t.Errorf("FetchPage calls/bucket = %d/%q, want 1/github/search", calls, report.RateLimitBucket)
	}
	if len(page.Events) != 1 {
		t.Fatalf("FetchPage events = %d, want only the matching account", len(page.Events))
	}
	raw := page.Events[0]
	if raw.ExternalID != "issue:103" || raw.Actors[0].Key.IdentityKey.Value != "42" {
		t.Errorf("stored issue = %+v, want account 42 issue #3", raw)
	}
	if !strings.Contains(string(raw.Payload), `"body":"preserved source field"`) {
		t.Errorf("issue payload = %s, want original source fields preserved", raw.Payload)
	}
	if page.Done {
		t.Error("FetchPage done = true, want the second search page and releases queued")
	}
	request.Cursor = page.NextCursor
	secondPage, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(second page): %v", err)
	}
	if calls != 2 || len(secondPage.Events) != 1 ||
		secondPage.Events[0].ExternalID != "issue:105" {
		t.Errorf("second search page = calls %d, events %+v; want issue #5 from page two", calls, secondPage.Events)
	}
}

func TestHistoryConnector_SearchFollowsLinkNextOnEmptyPage(t *testing.T) {
	var calls int
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/search/issues" {
			t.Errorf("request path = %q, want /search/issues", r.URL.Path)
		}
		if r.URL.Query().Get("per_page") != "7" {
			t.Errorf("per_page = %q, want 7", r.URL.Query().Get("per_page"))
		}
		switch r.URL.Query().Get("page") {
		case "1":
			w.Header().Set("Link", `<`+server.URL+`/search/issues?page=2&per_page=7>; rel="next"`)
			_, _ = w.Write([]byte(`{"total_count":1,"incomplete_results":false,"items":[]}`))
		case "2":
			_, _ = w.Write([]byte(`{
				"total_count":1,"incomplete_results":false,"items":[{
				  "id":106,"number":6,"title":"after empty page",
				  "repository_url":"` + server.URL + `/repos/owner/repo",
				  "created_at":"2020-01-01T15:00:00Z","user":{"id":42}
				}]}`))
		default:
			t.Errorf("search page = %q, want 1 or 2", r.URL.Query().Get("page"))
			http.Error(w, "unexpected search page", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"page_size":7,
		"login":"octocat","account_id":"42","stage":"discover","repos":["owner/repo"],
		"tasks":[{"kind":"authored_issue","start":"2020-01-01","end":"2020-01-01","page":1}]
	}`)
	request.PageSize = 7
	first, firstReport, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(first page): %v", err)
	}
	if calls != 1 || len(first.Events) != 0 || len(firstReport.Gaps) != 0 {
		t.Fatalf("FetchPage(first page) = calls %d, events %+v, gaps %+v; want one empty page without a gap",
			calls, first.Events, firstReport.Gaps)
	}
	var state scanState
	if err := json.Unmarshal([]byte(first.NextCursor), &state); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	if len(state.Tasks) == 0 || state.Tasks[0].Kind != "authored_issue" || state.Tasks[0].Page != 2 {
		t.Errorf("follow-up tasks = %+v, want authored issue page two", state.Tasks)
	}

	request.Cursor = first.NextCursor
	second, secondReport, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(second page): %v", err)
	}
	if calls != 2 || len(second.Events) != 1 || second.Events[0].ExternalID != "issue:106" || len(secondReport.Gaps) != 0 {
		t.Errorf("FetchPage(second page) = calls %d, events %+v, gaps %+v; want issue #6 without a gap",
			calls, second.Events, secondReport.Gaps)
	}
}

func TestHistoryConnector_SearchReportsGapWithoutUsableNextLink(t *testing.T) {
	for _, test := range []struct {
		name       string
		totalCount string
		page       string
		wantGap    bool
	}{
		{name: "reported results remain", totalCount: "101", page: "1", wantGap: true},
		{name: "empty page with remaining results", totalCount: "101", page: "2", wantGap: true},
		{name: "empty final page", totalCount: "100", page: "2", wantGap: false},
		{name: "page beyond bound", totalCount: "0", page: "11", wantGap: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"total_count":` + test.totalCount + `,"incomplete_results":false,"items":[]}`))
			}))
			defer server.Close()

			connector := NewHistoryConnector(NewClient("", server.Client()))
			connector.client.baseURL = server.URL
			request := historyRequest(t, `{
				"login":"octocat","account_id":"42","stage":"discover",
				"tasks":[{"kind":"authored_issue","start":"2020-01-01","end":"2020-01-01","page":`+test.page+`}]
			}`)
			_, report, err := connector.FetchPage(t.Context(), request)
			if err != nil {
				t.Fatalf("FetchPage: %v", err)
			}
			if test.wantGap && (len(report.Gaps) != 1 || report.Gaps[0].Reason != "GitHub search pagination ended before all reported results") {
				t.Errorf("FetchPage gaps = %+v, want one pagination gap", report.Gaps)
			}
			if !test.wantGap && len(report.Gaps) != 0 {
				t.Errorf("FetchPage gaps = %+v, want no pagination gap", report.Gaps)
			}
		})
	}
}

func TestHistoryConnector_RejectsInvalidCursorTaskDates(t *testing.T) {
	tests := []struct {
		name string
		task scanTask
	}{
		{
			name: "search start",
			task: scanTask{Kind: "authored_issue", Start: "2020-01-01T00:00:00Z", End: "2020-01-01", Page: 1},
		},
		{
			name: "search end",
			task: scanTask{Kind: "authored_issue", Start: "2020-01-01", End: "not-a-date", Page: 1},
		},
		{
			name: "count start",
			task: scanTask{Kind: "counts", Start: "2020-01-01", End: "2020-01-02T00:00:00Z"},
		},
		{
			name: "count end",
			task: scanTask{Kind: "counts", Start: "2020-01-01T00:00:00Z", End: "2020-01-02"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				t.Errorf("upstream request = %s %s, want none", r.Method, r.URL.Path)
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			}))
			defer server.Close()

			connector := NewHistoryConnector(NewClient("", server.Client()))
			connector.client.baseURL = server.URL
			stage := "discover"
			if tt.task.Kind == "counts" {
				stage = "counts"
			}
			cursor, err := json.Marshal(scanState{
				Login: "octocat", AccountID: "42", Stage: stage, Tasks: []scanTask{tt.task},
			})
			if err != nil {
				t.Fatalf("encode test cursor: %v", err)
			}
			_, _, err = connector.FetchPage(t.Context(), historyRequest(t, string(cursor)))
			if err == nil {
				t.Fatal("FetchPage error = nil, want invalid cursor error")
			}
			if got, want := err.Error(), "invalid GitHub history cursor"; got != want {
				t.Errorf("FetchPage error = %q, want %q", got, want)
			}
			if calls != 0 {
				t.Errorf("FetchPage upstream calls = %d, want 0", calls)
			}
		})
	}
}

func TestHistoryConnector_PrioritizesPullRequestDetailsBeforeNextSearchPage(t *testing.T) {
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/search/issues" || r.URL.Query().Get("page") != "1" {
			t.Errorf("search request = %s page %q, want page 1", r.URL.Path, r.URL.Query().Get("page"))
		}
		w.Header().Set("Link", `</search/issues?page=2>; rel="next"`)
		_, _ = w.Write([]byte(`{
			"total_count":101,"incomplete_results":false,"items":[{
			  "number":12,"repository_url":"` + server.URL + `/repos/owner/repo",
			  "created_at":"2020-01-01T12:00:00Z","user":{"id":42}
			}]}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover","repos":["owner/repo"],
		"tasks":[{"kind":"authored_pr","start":"2020-01-01","end":"2020-01-01","page":1}]
	}`)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	var state scanState
	if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	if len(state.Tasks) != 2 || state.Tasks[0].Kind != "pull_request_details" ||
		state.Tasks[1].Kind != "authored_pr" || state.Tasks[1].Page != 2 {
		t.Errorf("follow-up tasks = %+v, want PR details before search page two", state.Tasks)
	}
}

func TestHistoryConnector_CollectsCountsWhenNoRepositoriesAreKnown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/search/issues" {
			t.Errorf("request path = %q, want /search/issues", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"total_count":0,"incomplete_results":false,"items":[]}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover",
		"tasks":[{"kind":"authored_issue","start":"2020-01-01","end":"2020-01-01","page":1}]
	}`)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	var state scanState
	if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	if page.Done || len(state.Tasks) != 1 || state.Tasks[0].Kind != "counts" {
		t.Errorf("post-search state = done %t, tasks %+v; want GraphQL count task", page.Done, state.Tasks)
	}
	request.Cursor = page.NextCursor
	if bucket := connector.QuotaBucketFor(request); bucket != "github/graphql" {
		t.Errorf("QuotaBucketFor(count task) = %q, want github/graphql", bucket)
	}
}

func TestHistoryConnector_SearchSplitsCappedDateRanges(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"total_count":1000,"incomplete_results":false,"items":[]}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover","repos":["owner/repo"],
		"tasks":[{"kind":"authored_pr","start":"2020-01-01","end":"2020-01-02","page":1}]
	}`)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	var state scanState
	if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
		t.Fatalf("decode split cursor: %v", err)
	}
	if len(state.Tasks) != 2 || state.Tasks[0].Start != "2020-01-01" ||
		state.Tasks[0].End != "2020-01-01" || state.Tasks[1].Start != "2020-01-02" {
		t.Errorf("split tasks = %+v, want two one-day ranges", state.Tasks)
	}
}

func TestHistoryConnector_VerifiesRepositoryBeforeStoringActivity(t *testing.T) {
	var verified bool
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/issues":
			_, _ = w.Write([]byte(`{"total_count":1,"incomplete_results":false,"items":[{
				"id":107,"number":7,"title":"public search result","html_url":"https://github.com/owner/repo/issues/7",
				"repository_url":"` + server.URL + `/repos/owner/repo",
				"created_at":"2020-01-01T12:00:00Z","user":{"id":42}
			}]}`))
		case "/repos/owner/repo":
			verified = true
			_, _ = w.Write([]byte(`{"private":false,"visibility":"public"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover",
		"tasks":[{"kind":"authored_issue","start":"2020-01-01","end":"2020-01-01","page":1}]
	}`)
	first, firstReport, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(search): %v", err)
	}
	if len(first.Events) != 0 || len(firstReport.Errors) != 0 {
		t.Fatalf("FetchPage(search) = %+v, %+v; want no unverified events", first, firstReport)
	}
	request.Cursor = first.NextCursor
	second, secondReport, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(verify): %v", err)
	}
	if !verified || len(second.Events) != 1 || secondReport.RateLimitBucket != "github/core" {
		t.Fatalf("FetchPage(verify) = verified %t, events %d, bucket %q; want public verified event",
			verified, len(second.Events), secondReport.RateLimitBucket)
	}
}

func TestHistoryConnector_RejectsPrivateRepositoryEvents(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/owner/repo" {
			t.Errorf("request path = %q, want repository visibility lookup", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"private":true,"visibility":"private"}`))
	}))
	defer server.Close()

	record := json.RawMessage(`{"number":7,"user":{"id":42}}`)
	cursor, err := json.Marshal(scanState{
		Login: "octocat", AccountID: "42", Stage: "discover",
		Tasks: []scanTask{{Kind: "verify_repo", Repo: "owner/repo", EventType: "authored_issue", Records: []json.RawMessage{record}}},
	})
	if err != nil {
		t.Fatalf("encode test cursor: %v", err)
	}
	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, string(cursor))
	request.Cursor = string(cursor)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	if len(page.Events) != 0 {
		t.Errorf("private repository events = %d, want zero", len(page.Events))
	}
}

func TestHistoryConnector_VerifyRepoNotFoundRecordsGapAndContinues(t *testing.T) {
	var repositoryRequests, searchRequests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/secret/private-repo":
			repositoryRequests++
			w.WriteHeader(http.StatusNotFound)
		case "/search/issues":
			searchRequests++
			_, _ = w.Write([]byte(`{"total_count":0,"incomplete_results":false,"items":[]}`))
		default:
			t.Errorf("request path = %q, want repository verification or search", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	cursor, err := json.Marshal(scanState{
		Login: "octocat", AccountID: "42", Stage: "discover",
		Tasks: []scanTask{
			{
				Kind: "verify_repo", Repo: "secret/private-repo", EventType: "authored_issue",
				Records: []json.RawMessage{json.RawMessage(`{"number":7,"user":{"id":42}}`)},
			},
			{Kind: "authored_issue", Start: "2020-01-01", End: "2020-01-01", Page: 1},
		},
	})
	if err != nil {
		t.Fatalf("encode test cursor: %v", err)
	}
	request := historyRequest(t, string(cursor))
	page, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(404 verification): %v", err)
	}
	if repositoryRequests != 1 || page.NextCursor == "" || page.NextCursor == string(cursor) {
		t.Errorf("FetchPage(404 verification) requests/cursor = %d/%q, want one request and an advanced cursor",
			repositoryRequests, page.NextCursor)
	}
	if len(report.Gaps) != 1 {
		t.Fatalf("FetchPage(404 verification) gaps = %+v, want one explicit gap", report.Gaps)
	}
	gap := report.Gaps[0]
	if !gap.From.Equal(request.Window.From) || !gap.To.Equal(request.Window.To) || gap.Reason == "" || !gap.Boundary {
		t.Errorf("404 coverage gap = %+v, want the request window and a boundary gap", gap)
	}
	if strings.Contains(gap.Reason, "secret") || strings.Contains(gap.Reason, "private-repo") {
		t.Errorf("404 coverage gap reason = %q, want no private repository path", gap.Reason)
	}
	var state scanState
	if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
		t.Fatalf("decode advanced cursor: %v", err)
	}
	if len(state.Tasks) != 1 || state.Tasks[0].Kind != "authored_issue" {
		t.Errorf("advanced tasks = %+v, want the search task to continue", state.Tasks)
	}

	request.Cursor = page.NextCursor
	continued, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(next task): %v", err)
	}
	if searchRequests != 1 || len(continued.Events) != 0 {
		t.Errorf("next task requests/events = %d/%d, want one completed search", searchRequests, len(continued.Events))
	}
}

func TestHistoryConnector_VerifyRepoNotFoundUsesDefaultGapWindow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	cursor, err := json.Marshal(scanState{
		Login: "octocat", AccountID: "42", Stage: "discover",
		Tasks: []scanTask{
			{Kind: "verify_repo", Repo: "owner/repo"},
			{Kind: "authored_issue", Start: "2020-01-01", End: "2020-01-01", Page: 1},
		},
	})
	if err != nil {
		t.Fatalf("encode test cursor: %v", err)
	}
	request := historyRequest(t, string(cursor))
	request.Window = event.Window{}
	_, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(404 with zero window): %v", err)
	}
	if len(report.Gaps) != 1 {
		t.Fatalf("FetchPage(404 with zero window) gaps = %+v, want one gap", report.Gaps)
	}
	gap := report.Gaps[0]
	if gap.From.IsZero() || gap.To.IsZero() || !gap.From.Before(gap.To) {
		t.Errorf("404 coverage gap = %+v, want a valid default window", gap)
	}
}

func TestHistoryConnector_VerifyRepoNonNotFoundErrorStillFails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	cursor, err := json.Marshal(scanState{
		Login: "octocat", AccountID: "42", Stage: "discover",
		Tasks: []scanTask{{Kind: "verify_repo", Repo: "owner/repo"}},
	})
	if err != nil {
		t.Fatalf("encode test cursor: %v", err)
	}
	request := historyRequest(t, string(cursor))
	page, report, err := connector.FetchPage(t.Context(), request)
	if err == nil {
		t.Fatal("FetchPage(500 verification) error = nil, want an HTTP error")
	}
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusInternalServerError {
		t.Errorf("FetchPage(500 verification) error = %v, want HTTP 500 StatusError", err)
	}
	if page.NextCursor != "" || len(report.Gaps) != 0 {
		t.Errorf("FetchPage(500 verification) = cursor %q, gaps %+v; want no advance or gap", page.NextCursor, report.Gaps)
	}
}

func TestHistoryConnector_FetchesMergedPullRequestTimestamp(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/owner/repo/pulls/12" {
			t.Errorf("request path = %q, want pull request details", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{
			"id":112,"number":12,"title":"merged change","html_url":"https://github.com/owner/repo/pull/12",
			"created_at":"2020-01-01T12:00:00Z","closed_at":"2020-01-03T12:00:00Z",
			"merged_at":"2020-01-03T11:00:00Z","user":{"id":42}
		}`))
	}))
	defer server.Close()
	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	cursor := `{"login":"octocat","account_id":"42","stage":"discover","repos":["owner/repo"],"tasks":[{"kind":"pull_request_details","owner":"owner","repo":"repo","number":12}]}`
	request := historyRequest(t, cursor)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].OccurredAt == nil {
		t.Fatalf("pull request page events = %+v, want one raw event", page.Events)
	}
	registry, err := NewHistoryNormalizer()
	if err != nil {
		t.Fatalf("NewHistoryNormalizer: %v", err)
	}
	actions, err := registry.Normalize(page.Events[0])
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(actions) != 2 || actions[1].Kind != "pull_request_merged" ||
		actions[1].OccurredAt.Hour() != 11 || actions[1].Project != "owner/repo" {
		t.Errorf("pull request actions = %+v, want source merged timestamp and project", actions)
	}
}

func TestHistoryConnector_FetchesReviewsWithStableRepositoryIdentity(t *testing.T) {
	reviewPayload := `{"id":41,"state":"APPROVED","html_url":"https://github.com/owner/repo/pull/12#pullrequestreview-41","submitted_at":"2020-01-02T03:04:05Z","user":{"id":42},"source_field":"preserved"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/owner/repo/pulls/12/reviews" {
			t.Errorf("request path = %q, want pull request reviews", r.URL.Path)
		}
		_, _ = w.Write([]byte(`[` + reviewPayload + `,{
			"id":42,"state":"COMMENTED","submitted_at":"2020-01-02T03:04:05Z","user":{"id":99}
		}]`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover",
		"tasks":[{"kind":"reviews","owner":"owner","repo":"repo","number":12,"page":1}]
	}`)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	if len(page.Events) != 1 {
		t.Fatalf("review events = %d, want only the matching reviewer", len(page.Events))
	}
	review := page.Events[0]
	if review.ExternalID != "review:41" || string(review.Payload) != reviewPayload {
		t.Errorf("review identity/payload = %q/%s, want stable repo ID and original JSON",
			review.ExternalID, review.Payload)
	}
	registry, err := NewHistoryNormalizer()
	if err != nil {
		t.Fatalf("NewHistoryNormalizer: %v", err)
	}
	actions, err := registry.Normalize(review)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(actions) != 1 || actions[0].Project != "owner/repo" {
		t.Errorf("normalized review = %+v, want owner/repo project", actions)
	}
}

func TestHistoryConnector_ReleaseLimitRecordsGapAndContinues(t *testing.T) {
	fullPage := "[" + strings.TrimSuffix(strings.Repeat(
		`{"id":7,"published_at":"2020-01-01T12:00:00Z","author":{"id":99}},`, 100), ",") + "]"
	tests := []struct {
		name         string
		page         int
		linkNext     bool
		wantRequests int
		wantGaps     int
		wantNextPage int // 0 means the release task is finished
	}{
		{name: "full page before the limit continues", page: 99, wantRequests: 1, wantNextPage: 100},
		{name: "more releases than GitHub serves", page: 100, linkNext: true, wantRequests: 1, wantGaps: 1},
		{name: "exactly ten thousand releases", page: 100, wantRequests: 1},
		{name: "saved cursor past the limit", page: 101, wantGaps: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var requests int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.URL.Path != "/repos/big/repo/releases" {
					t.Errorf("request path = %q, want the big repository's releases", r.URL.Path)
				}
				if page := r.URL.Query().Get("page"); page == "101" {
					http.Error(w, `{"message":"Only the first 10000 results are available."}`, http.StatusUnprocessableEntity)
					return
				}
				if tt.linkNext {
					w.Header().Set("Link", `<https://api.github.com/x?page=101>; rel="next", <https://api.github.com/x?page=128>; rel="last"`)
				}
				_, _ = w.Write([]byte(fullPage))
			}))
			defer server.Close()
			connector := NewHistoryConnector(NewClient("", server.Client()))
			connector.client.baseURL = server.URL
			request := historyRequest(t, fmt.Sprintf(`{
				"login":"octocat","account_id":"42","stage":"releases","repos":["big/repo","next/repo"],
				"tasks":[{"kind":"releases","repo":"big/repo","page":%d},{"kind":"releases","repo":"next/repo","page":1}]
			}`, tt.page))

			page, report, err := connector.FetchPage(t.Context(), request)
			if err != nil {
				t.Fatalf("FetchPage: %v", err)
			}
			if requests != tt.wantRequests {
				t.Errorf("upstream requests = %d, want %d", requests, tt.wantRequests)
			}
			if len(report.Gaps) != tt.wantGaps {
				t.Fatalf("gaps = %+v, want %d", report.Gaps, tt.wantGaps)
			}
			for _, gap := range report.Gaps {
				if !gap.Boundary || strings.Contains(gap.Reason, "big/repo") {
					t.Errorf("gap = %+v, want a boundary gap that does not name the repository", gap)
				}
			}
			var cursor struct {
				Tasks []struct {
					Repo string `json:"repo"`
					Page int    `json:"page"`
				} `json:"tasks"`
			}
			if err := json.Unmarshal([]byte(page.NextCursor), &cursor); err != nil {
				t.Fatalf("decode next cursor: %v", err)
			}
			if page.Done || len(cursor.Tasks) == 0 {
				t.Fatalf("page done = %t, tasks = %+v; want the next repository still queued", page.Done, cursor.Tasks)
			}
			first := cursor.Tasks[0]
			if tt.wantNextPage == 0 && first.Repo != "next/repo" {
				t.Errorf("next task = %+v, want next/repo", first)
			}
			if tt.wantNextPage != 0 && (first.Repo != "big/repo" || first.Page != tt.wantNextPage) {
				t.Errorf("next task = %+v, want big/repo page %d", first, tt.wantNextPage)
			}
		})
	}
}

func TestHistoryConnector_FetchesPublicReleaseAndPreservesSourcePayload(t *testing.T) {
	releasePayload := `{"id":77,"name":"v1","html_url":"https://github.com/owner/repo/releases/tag/v1","published_at":"2020-01-02T03:04:05Z","author":{"id":42},"source_field":"preserved"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/owner/repo/releases" {
			t.Errorf("request path = %q, want repository releases", r.URL.Path)
		}
		_, _ = w.Write([]byte(`[` + releasePayload + `,{
			"id":78,"name":"other","published_at":"2020-01-02T03:04:05Z","author":{"id":99}
		}]`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"releases","repos":["owner/repo"],
		"tasks":[{"kind":"releases","repo":"owner/repo","page":1}]
	}`)
	page, _, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	if len(page.Events) != 1 {
		t.Fatalf("release events = %d, want only the tracked author", len(page.Events))
	}
	release := page.Events[0]
	if release.ExternalID != "release:77" || string(release.Payload) != releasePayload {
		t.Errorf("release identity/payload = %q/%s, want stable repo ID and original JSON",
			release.ExternalID, release.Payload)
	}
	registry, err := NewHistoryNormalizer()
	if err != nil {
		t.Fatalf("NewHistoryNormalizer: %v", err)
	}
	actions, err := registry.Normalize(release)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(actions) != 1 || actions[0].Project != "owner/repo" {
		t.Errorf("normalized release = %+v, want owner/repo project", actions)
	}
}

func TestHistoryConnector_RateLimitRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "9")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{
		"login":"octocat","account_id":"42","stage":"discover",
		"tasks":[{"kind":"authored_issue","start":"2020-01-01","end":"2020-01-01","page":1}]
	}`)
	_, report, err := connector.FetchPage(t.Context(), request)
	if err == nil {
		t.Fatal("FetchPage error = nil, want rate-limit error")
	}
	if report.RateLimitRemaining == nil || *report.RateLimitRemaining != 0 ||
		report.RateLimitResetAt == nil || time.Until(*report.RateLimitResetAt) < 8*time.Second {
		t.Errorf("rate-limit report = %+v, want zero remaining and Retry-After reset", report)
	}
}

func TestClient_ResolveAccountTransportErrorOmitsRequestURL(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	client := NewClient("test-token", nil)
	client.baseURL = server.URL
	server.Close()

	_, _, err := client.ResolveAccount(t.Context(), "private-login")
	if err == nil {
		t.Fatal("ResolveAccount against a closed server succeeded, want a transport error")
	}
	if strings.Contains(err.Error(), "private-login") {
		t.Errorf("transport error leaks the request URL: %v", err)
	}
}

func TestHistoryConnector_ResolveAccountRateLimitReport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/users/octocat" {
			t.Errorf("request path = %q, want /users/octocat", r.URL.Path)
		}
		w.Header().Set("Retry-After", "9")
		w.Header().Set("X-RateLimit-Limit", "60")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, "")
	request.IdentityKeys = []event.ActorKey{{
		IdentityKey: identity.Key{Kind: identity.KindLogin, Value: "octocat"},
	}}
	_, report, err := connector.FetchPage(t.Context(), request)
	if err == nil {
		t.Fatal("FetchPage(login-only request) error = nil, want rate-limit error")
	}
	if report.RateLimitBucket != "github/core" || report.RateLimitLimit == nil ||
		*report.RateLimitLimit != 60 || report.RateLimitRemaining == nil ||
		*report.RateLimitRemaining != 0 || report.RateLimitResetAt == nil ||
		time.Until(*report.RateLimitResetAt) < 8*time.Second {
		t.Errorf("FetchPage(login-only request) report = %+v; want core quota and Retry-After metadata", report)
	}
}

func TestHistoryConnector_RefreshesRenamedLoginFromStableNodeID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/graphql" || r.Method != http.MethodPost {
			t.Errorf("GraphQL request = %s %s, want POST /graphql", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"data":{"node":{"databaseId":42,"login":"new-login"}}}`))
	}))
	defer server.Close()

	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, "")
	request.AccountNodeID = "MDQ6VXNlcjQy"
	request.CurrentLogin = "old-login"
	if got := connector.QuotaBucketFor(request); got != "github/graphql" {
		t.Fatalf("QuotaBucketFor(initial node refresh) = %q, want github/graphql", got)
	}
	page, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	var state scanState
	if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
		t.Fatalf("decode refreshed scan cursor: %v", err)
	}
	if state.Login != "new-login" || report.RateLimitBucket != "github/graphql" ||
		len(state.Tasks) == 0 || state.Tasks[0].Kind != "owned_repos" {
		t.Errorf("refreshed cursor/report = login %q, bucket %q, tasks %+v",
			state.Login, report.RateLimitBucket, state.Tasks)
	}
}

func TestHistoryConnector_StoresGraphQLAggregatesSeparately(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/graphql" || r.Method != http.MethodPost {
			t.Errorf("GraphQL request = %s %s, want POST /graphql", r.Method, r.URL.Path)
		}
		var request struct {
			Query string `json:"query"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode GraphQL request: %v", err)
		}
		if strings.Contains(request.Query, "includePrivateContributions") ||
			strings.Contains(request.Query, "contributionCalendar") ||
			!strings.Contains(request.Query, "repository { visibility }") {
			t.Errorf("GraphQL query = %q, want supported per-repository public aggregates", request.Query)
		}
		_, _ = w.Write([]byte(`{"data":{"user":{"contributionsCollection":{
			"commits":[
			  {"repository":{"visibility":"PUBLIC"},"contributions":{"nodes":[{"occurredAt":"2020-01-01T00:00:00Z","commitCount":4}],"pageInfo":{"hasNextPage":false}}},
			  {"repository":{"visibility":"PRIVATE"},"contributions":{"nodes":[{"occurredAt":"2020-01-01T00:00:00Z","commitCount":99}],"pageInfo":{"hasNextPage":false}}},
			  {"repository":{"visibility":"INTERNAL"},"contributions":{"nodes":[{"occurredAt":"2020-01-01T00:00:00Z","commitCount":50}],"pageInfo":{"hasNextPage":false}}}
			],
			"issues":[{"repository":{"visibility":"PUBLIC"},"contributions":{"nodes":[{"occurredAt":"2020-02-01T12:00:00Z"}],"pageInfo":{"hasNextPage":false}}}],
			"pull_requests":[],
			"reviews":[]
		}}}}`))
	}))
	defer server.Close()
	connector := NewHistoryConnector(NewClient("", server.Client()))
	connector.client.baseURL = server.URL
	cursor := `{"login":"octocat","account_id":"42","stage":"counts","tasks":[{"kind":"counts","start":"2020-01-01T00:00:00Z","end":"2021-01-01T00:00:00Z"}]}`
	request := historyRequest(t, cursor)
	page, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	if len(page.Events) != 0 || !page.Done {
		t.Errorf("aggregate page events/done = %d/%t, want 0/true", len(page.Events), page.Done)
	}
	if len(report.ContributionCounts) != 366*5 || report.RateLimitBucket != "github/graphql" {
		t.Fatalf("FetchReport counts/bucket = %d/%q, want 1830/graphql",
			len(report.ContributionCounts), report.RateLimitBucket)
	}
	for _, count := range report.ContributionCounts {
		var want int64
		if count.Date.Format("2006-01-02") == "2020-01-01" && (count.Metric == "commits" || count.Metric == "daily_total") {
			want = 4
		}
		if count.Date.Format("2006-01-02") == "2020-02-01" && (count.Metric == "issues" || count.Metric == "daily_total") {
			want = 1
		}
		if count.Value != want {
			t.Errorf("daily count on %s for %s = %d, want %d", count.Date, count.Metric, count.Value, want)
		}
	}
	if report.CoverageScope != historyCoverageScope {
		t.Errorf("final coverage scope = %q, want %q", report.CoverageScope, historyCoverageScope)
	}
	if report.ContributionCounts[0].Metric == "event" {
		t.Error("GraphQL aggregate was represented as a timeline event")
	}
}

func TestHistoryNormalizer_MapsSourceBackedActions(t *testing.T) {
	registry, err := NewHistoryNormalizer()
	if err != nil {
		t.Fatalf("NewHistoryNormalizer: %v", err)
	}
	occurred := time.Date(2022, 4, 1, 12, 0, 0, 0, time.UTC)
	forgeID := uuid.New()
	raw := event.RawEvent{
		ForgeInstanceID: forgeID, Source: historySource, ExternalID: "pull_request:112",
		Kind: "pull_request", OccurredAt: &occurred, PayloadSchemaVersion: 1,
		Payload: json.RawMessage(`{
			"title":"A change","html_url":"https://github.com/owner/repo/pull/12",
			"created_at":"2022-04-01T12:00:00Z","merged_at":"2022-04-03T12:00:00Z",
			"repository_url":"https://api.github.com/repos/owner/repo"
		}`),
		Actors: []event.Actor{{Key: event.ActorKey{
			IdentityKey:     identity.Key{Kind: identity.KindAccountID, Value: strconv.Itoa(42)},
			ForgeInstanceID: &forgeID,
		}, Role: "author"}},
	}
	actions, err := registry.Normalize(raw)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if len(actions) != 2 || actions[0].Kind != "pull_request_opened" ||
		actions[1].Kind != "pull_request_merged" || actions[1].OccurredAt.Day() != 3 {
		t.Errorf("normalized actions = %+v, want opened and merged actions with source timestamps", actions)
	}
}

func TestHistoryConnector_PublicSearchDoesNotCheckpointPrivatePayloads(t *testing.T) {
	for _, kind := range []string{"authored_issue", "authored_pr", "review_candidates"} {
		t.Run(kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.Contains(r.URL.Query().Get("q"), " is:public ") {
					t.Errorf("search query = %q, want public-only qualifier", r.URL.Query().Get("q"))
					_, _ = w.Write([]byte(`{"total_count":1,"items":[{"number":9,"title":"PRIVATE_SENTINEL","repository_url":"http://` + r.Host + `/repos/secret/repo","user":{"id":42}}]}`))
					return
				}
				_, _ = w.Write([]byte(`{"total_count":0,"items":[]}`))
			}))
			defer server.Close()
			connector := NewHistoryConnector(NewClient("test-token", server.Client()))
			connector.client.baseURL = server.URL
			cursor, err := json.Marshal(scanState{
				Login: "octocat", AccountID: "42", Stage: "discover",
				Tasks: []scanTask{{Kind: kind, Start: "2020-01-01", End: "2020-01-01", Page: 1}},
			})
			if err != nil {
				t.Fatalf("encode cursor: %v", err)
			}
			page, _, err := connector.FetchPage(t.Context(), historyRequest(t, string(cursor)))
			if err != nil {
				t.Fatalf("FetchPage: %v", err)
			}
			if len(page.Events) != 0 || strings.Contains(page.NextCursor, "PRIVATE_SENTINEL") ||
				strings.Contains(page.NextCursor, "secret/repo") {
				t.Errorf("FetchPage = %+v, want no private events or checkpointed payloads", page)
			}
		})
	}
}

func TestHistoryConnector_ReviewBackfillIncludesPRsPredatingAccount(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/issues":
			if strings.Contains(r.URL.Query().Get("q"), "created:2008-01-01") {
				_, _ = w.Write([]byte(`{"total_count":1,"items":[{"id":8,"number":8,"repository_url":"http://` + r.Host + `/repos/owner/repo","created_at":"2009-01-01T00:00:00Z","user":{"id":99}}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"total_count":0,"items":[]}`))
		case "/repos/owner/repo/pulls/8/reviews":
			_, _ = w.Write([]byte(`[{"id":55,"submitted_at":"2020-01-01T12:00:00Z","user":{"id":42}}]`))
		default:
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	defer server.Close()
	connector := NewHistoryConnector(NewClient("test-token", server.Client()))
	connector.client.baseURL = server.URL
	for _, mode := range []string{"backfill", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			request := historyRequest(t, "")
			request.ScanMode = mode
			page, _, err := connector.FetchPage(t.Context(), request)
			if err != nil {
				t.Fatalf("FetchPage: %v", err)
			}
			var state scanState
			if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
				t.Fatalf("decode cursor: %v", err)
			}
			if len(state.Tasks) != 3 {
				t.Fatalf("tasks = %+v, want three searches", state.Tasks)
			}
			for _, task := range state.Tasks {
				want := "2020-01-01"
				if task.Kind == "review_candidates" && mode == "backfill" {
					want = "2008-01-01"
				}
				if task.Start != want {
					t.Errorf("%s %s start = %s, want %s", mode, task.Kind, task.Start, want)
				}
			}
			if mode == "backfill" {
				state.Tasks = state.Tasks[2:]
				state.Repos = []string{"owner/repo"}
				cursor, err := json.Marshal(state)
				if err != nil {
					t.Fatalf("encode review search: %v", err)
				}
				request.Cursor = string(cursor)
				searchPage, _, err := connector.FetchPage(t.Context(), request)
				if err != nil {
					t.Fatalf("FetchPage(old PR search): %v", err)
				}
				request.Cursor = searchPage.NextCursor
				reviewPage, _, err := connector.FetchPage(t.Context(), request)
				if err != nil || len(reviewPage.Events) != 1 || reviewPage.Events[0].ExternalID != "review:55" {
					t.Errorf("FetchPage(old PR reviews) = %+v, %v; want tracked person's later review", reviewPage, err)
				}
			}
		})
	}
}

func TestHistoryConnector_RevalidatesKnownRepositoriesForNewRelease(t *testing.T) {
	var verified bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/users/octocat/repos":
			_, _ = w.Write([]byte(`[]`))
		case "/repos/other/repo":
			verified = true
			_, _ = w.Write([]byte(`{"visibility":"public","private":false}`))
		case "/repos/secret/repo":
			_, _ = w.Write([]byte(`{"visibility":"private","private":true}`))
		case "/search/issues":
			_, _ = w.Write([]byte(`{"total_count":0,"items":[]}`))
		case "/repos/other/repo/releases":
			if !verified {
				t.Error("release fetched before visibility revalidation")
			}
			_, _ = w.Write([]byte(`[{"id":77,"html_url":"https://github.com/other/repo/releases/tag/v2","published_at":"2020-01-01T12:00:00Z","author":{"id":42}}]`))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	connector := NewHistoryConnector(NewClient("test-token", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, "")
	request.ScanMode = "incremental"
	request.KnownRepositories = []string{"other/repo", "secret/repo"}
	var events []event.RawEvent
	for range 7 {
		page, report, err := connector.FetchPage(t.Context(), request)
		if err != nil {
			t.Fatalf("FetchPage: %v", err)
		}
		for _, repo := range report.KnownRepositories {
			if repo == "secret/repo" {
				t.Error("private repository was retained as verified public")
			}
		}
		events = append(events, page.Events...)
		request.Cursor = page.NextCursor
	}
	if len(events) != 1 || events[0].ExternalID != "release:77" {
		t.Errorf("incremental events = %+v, want release from previously discovered non-owned repository", events)
	}
}

func TestHistoryConnector_ImmutableIDsSurviveRepositoryRename(t *testing.T) {
	for _, kind := range []string{"authored_issue", "pull_request_details", "reviews", "releases"} {
		t.Run(kind, func(t *testing.T) {
			repository := "owner/old"
			var server *httptest.Server
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				record := `{"id":123,"number":7,"created_at":"2020-01-01T12:00:00Z","submitted_at":"2020-01-01T12:00:00Z","published_at":"2020-01-01T12:00:00Z","user":{"id":42},"author":{"id":42},"html_url":"https://github.com/` + repository + `/issues/7","repository_url":"` + server.URL + `/repos/` + repository + `"}`
				switch kind {
				case "authored_issue":
					_, _ = w.Write([]byte(`{"total_count":1,"items":[` + record + `]}`))
				case "pull_request_details":
					_, _ = w.Write([]byte(record))
				default:
					_, _ = w.Write([]byte(`[` + record + `]`))
				}
			}))
			defer server.Close()
			connector := NewHistoryConnector(NewClient("test-token", server.Client()))
			connector.client.baseURL = server.URL
			registry, err := NewHistoryNormalizer()
			if err != nil {
				t.Fatalf("NewHistoryNormalizer: %v", err)
			}
			var externalID string
			for _, name := range []string{"old", "renamed"} {
				repository = "owner/" + name
				task := scanTask{Kind: kind, Owner: "owner", Repo: name, Number: 7, Page: 1, Start: "2020-01-01", End: "2020-01-01"}
				if kind == "releases" {
					task.Repo = repository
				}
				cursor, err := json.Marshal(scanState{
					Login: "octocat", AccountID: "42", Stage: "discover",
					Repos: []string{repository}, Tasks: []scanTask{task},
				})
				if err != nil {
					t.Fatalf("encode cursor: %v", err)
				}
				page, _, err := connector.FetchPage(t.Context(), historyRequest(t, string(cursor)))
				if err != nil || len(page.Events) != 1 {
					t.Fatalf("FetchPage(%s) = %+v, %v; want one record", repository, page, err)
				}
				raw := page.Events[0]
				if externalID != "" && raw.ExternalID != externalID {
					t.Errorf("renamed external ID = %s, want %s", raw.ExternalID, externalID)
				}
				externalID = raw.ExternalID
				actions, err := registry.Normalize(raw)
				if err != nil || len(actions) != 1 || actions[0].Project != repository {
					t.Errorf("Normalize(%s) = %+v, %v; want current project metadata", raw.ExternalID, actions, err)
				}
			}
		})
	}
}

func TestHistoryConnector_SplitsCappedAggregatesAndReportsDailyGaps(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"user":{"contributionsCollection":{
			"commits":[{"repository":{"visibility":"PUBLIC"},"contributions":{"nodes":[],"pageInfo":{"hasNextPage":true}}}],
			"issues":[],"pull_requests":[],"reviews":[]
		}}}}`))
	}))
	defer server.Close()
	connector := NewHistoryConnector(NewClient("test-token", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{"login":"octocat","account_id":"42","stage":"counts","tasks":[{"kind":"counts","start":"2020-01-01T00:00:00Z","end":"2020-01-03T00:00:00Z"}]}`)
	page, report, err := connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage: %v", err)
	}
	var state scanState
	if err := json.Unmarshal([]byte(page.NextCursor), &state); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	if len(state.Tasks) != 2 || state.Tasks[0].End != "2020-01-02T00:00:00Z" ||
		len(report.ContributionCounts) != 0 || len(report.Gaps) != 0 {
		t.Fatalf("split aggregate = %+v, %+v; want two daily tasks and no partial counts", state, report)
	}
	request.Cursor = page.NextCursor
	_, report, err = connector.FetchPage(t.Context(), request)
	if err != nil {
		t.Fatalf("FetchPage(daily): %v", err)
	}
	if len(report.Gaps) != 1 || len(report.ContributionCounts) != 0 ||
		!report.Gaps[0].From.Equal(request.Window.From) || !report.Gaps[0].To.Equal(request.Window.To) {
		t.Errorf("daily capped report = %+v, want explicit gap and no misleading totals", report)
	}
}

func TestHistoryConnector_AggregateRepositoryCap(t *testing.T) {
	for _, repoCount := range []int{99, 100} {
		t.Run(strconv.Itoa(repoCount), func(t *testing.T) {
			repos := make([]string, repoCount)
			for i := range repos {
				repos[i] = `{"repository":{"visibility":"PUBLIC"},"contributions":{"nodes":[],"pageInfo":{"hasNextPage":false}}}`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"data":{"user":{"contributionsCollection":{"commits":[` +
					strings.Join(repos, ",") + `],"issues":[],"pull_requests":[],"reviews":[]}}}}`))
			}))
			defer server.Close()
			connector := NewHistoryConnector(NewClient("test-token", server.Client()))
			connector.client.baseURL = server.URL
			request := historyRequest(t, `{"login":"octocat","account_id":"42","stage":"counts","tasks":[{"kind":"counts","start":"2020-01-01T00:00:00Z","end":"2020-01-03T00:00:00Z"}]}`)
			page, report, err := connector.FetchPage(t.Context(), request)
			if err != nil {
				t.Fatalf("FetchPage: %v", err)
			}
			if repoCount == 100 {
				if page.Done || len(report.ContributionCounts) != 0 {
					t.Errorf("capped aggregate page = %+v, %+v; want subdivision without partial counts", page, report)
				}
			} else if !page.Done || len(report.ContributionCounts) != 10 {
				t.Errorf("uncapped aggregate page = %+v, %+v; want two days of observations", page, report)
			}
		})
	}
}

func TestHistoryConnector_AggregatesNormalizePartialDayCursor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Variables map[string]string `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
			http.Error(w, "invalid query", http.StatusBadRequest)
			return
		}
		if body.Variables["from"] != "2020-01-01T00:00:00Z" || body.Variables["to"] != "2020-01-01T23:59:59Z" {
			t.Errorf("aggregate bounds = %v, want whole UTC day with inclusive GraphQL end", body.Variables)
		}
		_, _ = w.Write([]byte(`{"data":{"user":{"contributionsCollection":{
			"commits":[{"repository":{"visibility":"PUBLIC"},"contributions":{"nodes":[{"occurredAt":"2020-01-01T00:00:00Z","commitCount":4}],"pageInfo":{"hasNextPage":false}}}],
			"issues":[],"pull_requests":[],"reviews":[]
		}}}}`))
	}))
	defer server.Close()
	connector := NewHistoryConnector(NewClient("test-token", server.Client()))
	connector.client.baseURL = server.URL
	request := historyRequest(t, `{"login":"octocat","account_id":"42","stage":"counts","tasks":[{"kind":"counts","start":"2020-01-01T12:00:00Z","end":"2020-01-01T18:00:00Z"}]}`)
	_, report, err := connector.FetchPage(t.Context(), request)
	if err != nil || len(report.ContributionCounts) != 5 {
		t.Fatalf("FetchPage(partial day) = %+v, %v; want one whole day", report, err)
	}
	if report.ContributionCounts[0].Value != 4 || report.ContributionCounts[4].Value != 4 {
		t.Errorf("partial-day aggregate = %+v, want 4 public commits and daily total", report.ContributionCounts)
	}
}

func historyRequest(t *testing.T, cursor string) event.PageRequest {
	t.Helper()
	forgeID := uuid.New()
	request := event.PageRequest{
		PersonID: uuid.New(), ForgeInstanceID: forgeID, Source: historySource,
		PageSize: 100,
		IdentityKeys: []event.ActorKey{
			{IdentityKey: identity.Key{Kind: identity.KindLogin, Value: "octocat"}, ForgeInstanceID: &forgeID},
			{IdentityKey: identity.Key{Kind: identity.KindAccountID, Value: "42"}, ForgeInstanceID: &forgeID},
		},
		Window: event.Window{
			From: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
			To:   time.Date(2020, 1, 2, 0, 0, 0, 0, time.UTC),
		},
		Cursor: cursor,
	}
	if err := request.Validate(); err != nil {
		t.Fatalf("validate test request: %v", err)
	}
	return request
}
