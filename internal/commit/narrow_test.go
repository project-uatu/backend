// SPDX-License-Identifier: Apache-2.0

package commit

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/project-uatu/backend/internal/event"
)

func TestCursor_NarrowHalvesThenRecordsGapForShortRange(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	request := event.PageRequest{Window: event.Window{From: from, To: from.Add(80 * 24 * time.Hour)}}
	cursor := Cursor{Page: 3, AuthorFilter: 1}

	gap, remaining, err := cursor.Narrow(request, time.Time{})
	if err != nil || gap != nil || !remaining {
		t.Fatalf("Narrow(first) = %+v, %t, %v; want two halves and no gap", gap, remaining, err)
	}
	middle := from.Add(40 * 24 * time.Hour)
	if len(cursor.Ranges) != 2 || !cursor.Ranges[0].To.Equal(middle) || !cursor.Ranges[1].From.Equal(middle) ||
		cursor.Page != 1 || cursor.AuthorFilter != 1 {
		t.Fatalf("cursor = %+v, want halves meeting at %v from page 1 with the same author filter", cursor, middle)
	}
	if window := cursor.Window(request); !window.From.Equal(from) || !window.To.Equal(middle) {
		t.Errorf("Window = %+v, want the first half", window)
	}

	gap, remaining, err = cursor.Narrow(request, time.Time{})
	if err != nil || gap != nil || !remaining || len(cursor.Ranges) != 3 {
		t.Fatalf("Narrow(second) = %+v, %t, %v with %d ranges; want the first half split", gap, remaining, err, len(cursor.Ranges))
	}
	gap, remaining, err = cursor.Narrow(request, time.Time{})
	if err != nil || gap == nil || !remaining {
		t.Fatalf("Narrow(short range) = %+v, %t, %v; want a gap and ranges left", gap, remaining, err)
	}
	if !gap.From.Equal(from) || !gap.To.Equal(from.Add(20*24*time.Hour)) || !gap.Boundary ||
		gap.Reason != ServerFailureGapReason {
		t.Errorf("gap = %+v, want a boundary gap for the first 20 days", gap)
	}
	if cursor.AuthorFilter != 0 || len(cursor.Ranges) != 2 {
		t.Errorf("cursor = %+v, want the next range from the first author filter", cursor)
	}

	encoded, err := cursor.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	decoded, err := DecodeCursor(encoded)
	if err != nil || len(decoded.Ranges) != 2 || !decoded.Ranges[0].From.Equal(cursor.Ranges[0].From) {
		t.Errorf("DecodeCursor(%s) = %+v, %v; want the pending ranges", encoded, decoded, err)
	}
	if !cursor.FinishRange() || len(cursor.Ranges) != 1 || cursor.FinishRange() {
		t.Errorf("FinishRange left %+v, want one range and then false", cursor.Ranges)
	}
}

func TestDecodeCursor_rejectsInvalidRange(t *testing.T) {
	if _, err := DecodeCursor(`{"page":1,"ranges":[{"from":"2024-02-01T00:00:00Z","to":"2024-01-01T00:00:00Z"}]}`); err == nil {
		t.Error("DecodeCursor accepted a range that ends before it starts")
	}
}

func TestCursor_ListingFailed(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	long := []Range{{From: from, To: from.AddDate(1, 0, 0)}}
	short := []Range{{From: from, To: from.AddDate(0, 0, 20)}}
	tests := []struct {
		name          string
		cursor        Cursor
		failures      int
		failedFetches int // includes failures for other reasons
		lastAttempt   bool
		paused        bool
		wantRetry     bool
		wantProbe     bool
		wantPages     int
		wantRanges    int
	}{
		{name: "first failures retry", failures: FailureRetries - 1, wantRetry: true},
		{name: "repeated failure schedules a repository check", failures: FailureRetries, failedFetches: FailureRetries,
			wantProbe: true, wantPages: 3},
		{name: "failures for other reasons count against the page budget", failures: FailureRetries, failedFetches: 5,
			wantProbe: true, wantPages: 6},
		{name: "last attempt goes to the check instead of failing the job", lastAttempt: true, wantProbe: true, wantPages: 1},
		{name: "last attempt checks a short range without retries", cursor: Cursor{Ranges: short}, lastAttempt: true,
			wantProbe: true, wantPages: 1, wantRanges: 1},
		{name: "requested pause always retries", failures: FailureRetries, paused: true, wantRetry: true},
		{name: "long degraded range is checked without retries", cursor: Cursor{Ranges: long, Pages: 4}, wantProbe: true,
			wantPages: 5, wantRanges: 1},
		{name: "short degraded range retries first", cursor: Cursor{Ranges: short}, failures: FailureRetries - 1,
			wantRetry: true, wantRanges: 1},
		{name: "short degraded range is checked before its gap", cursor: Cursor{Ranges: short}, failures: FailureRetries,
			failedFetches: FailureRetries, wantProbe: true, wantPages: 3, wantRanges: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var report event.FetchReport
			if tt.paused {
				zero := 0
				report.RateLimitRemaining = &zero
			}
			cursor := tt.cursor
			cursor.Page = 2
			request := event.PageRequest{
				CursorFailures: tt.failures, CursorFailedFetches: tt.failedFetches, LastAttempt: tt.lastAttempt,
				Window: event.Window{From: from, To: from.AddDate(1, 0, 0)},
			}
			outcome := cursor.ListingFailed(request, &report, 502)
			if outcome.Retry != tt.wantRetry || (cursor.Probe == 502) != tt.wantProbe || len(outcome.Gaps) != 0 {
				t.Errorf("outcome = %+v, probe = %d; want retry %t, probe %t and no gap", outcome, cursor.Probe, tt.wantRetry, tt.wantProbe)
			}
			if !report.ServerFailure {
				t.Error("report does not mark the server failure for the cursor failure count")
			}
			if cursor.Pages != max(tt.wantPages, tt.cursor.Pages) || len(cursor.Ranges) != tt.wantRanges {
				t.Errorf("cursor = %+v, want %d pages and %d ranges", cursor, tt.wantPages, tt.wantRanges)
			}
		})
	}
}

func TestCursor_ProbeResult(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	request := event.PageRequest{Window: event.Window{From: from, To: from.AddDate(1, 0, 0)}}
	short := []Range{{From: from, To: from.AddDate(0, 0, 20)}, {From: from.AddDate(0, 0, 20), To: from.AddDate(0, 0, 40)}}
	tests := []struct {
		name     string
		cursor   Cursor
		status   int
		err      error
		maxPages int
		want     FailureOutcome
		wantGaps []string
	}{
		{name: "reachable repository is narrowed", cursor: Cursor{Page: 1, Probe: 500}, maxPages: 10,
			want: FailureOutcome{Action: "narrowed date range: server errors"}},
		{name: "reachable repository gets a gap for a short range", cursor: Cursor{Page: 1, Probe: 500, Ranges: short},
			maxPages: 10, want: FailureOutcome{Action: "skipped date range: server errors"},
			wantGaps: []string{ServerFailureGapReason}},
		{name: "page budget ends the repository", cursor: Cursor{Page: 1, Probe: 500, Pages: 9}, maxPages: 10,
			want: FailureOutcome{Finished: true, Action: "gave up: server errors"}, wantGaps: []string{pageLimitGapReason}},
		{name: "forge outage retries without a gap", cursor: Cursor{Page: 1, Probe: 500, Ranges: short}, status: 502,
			err: errors.New("forge returned HTTP 502"), maxPages: 10, want: FailureOutcome{Retry: true}},
		{name: "transport failure retries without a gap", cursor: Cursor{Page: 1, Probe: 500},
			err: errors.New("connection reset"), maxPages: 10, want: FailureOutcome{Retry: true}},
		{name: "repository that stopped being public is skipped", cursor: Cursor{Page: 1, Probe: 500},
			err: ErrRepositoryChanged, maxPages: 10, want: FailureOutcome{Unavailable: true}},
		{name: "removed repository is skipped", cursor: Cursor{Page: 1, Probe: 500}, status: 404,
			err: errors.New("forge returned HTTP 404"), maxPages: 10, want: FailureOutcome{Unavailable: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cursor := tt.cursor
			got, err := cursor.ProbeResult(request, time.Time{}, tt.maxPages, tt.status, tt.err)
			if err != nil {
				t.Fatalf("ProbeResult: %v", err)
			}
			var reasons []string
			for _, gap := range got.Gaps {
				reasons = append(reasons, gap.Reason)
			}
			got.Gaps = nil
			if got.Retry != tt.want.Retry || got.Unavailable != tt.want.Unavailable || got.Finished != tt.want.Finished ||
				got.Action != tt.want.Action || !slices.Equal(reasons, tt.wantGaps) {
				t.Errorf("ProbeResult = %+v with gaps %q, want %+v with gaps %q", got, reasons, tt.want, tt.wantGaps)
			}
			if tt.err != nil && (cursor.Probe != 500 || cursor.Pages != tt.cursor.Pages) {
				t.Errorf("cursor = %+v, want the check still pending and nothing counted", cursor)
			}
			if tt.err == nil && (cursor.Probe != 0 || cursor.Pages != tt.cursor.Pages+1) {
				t.Errorf("cursor = %+v, want the check cleared and counted as one page", cursor)
			}
		})
	}
}

func TestCursor_PageLimitGapCoversOnlyUnreadRanges(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	request := event.PageRequest{Window: event.Window{From: from, To: from.AddDate(1, 0, 0)}}
	whole, err := Cursor{}.PageLimitGap(request, time.Time{})
	if err != nil || !whole.From.Equal(from) || !whole.To.Equal(request.Window.To) {
		t.Errorf("PageLimitGap(whole window) = %+v, %v; want the request window", whole, err)
	}
	// The first half was read; two ranges of the second half are still pending.
	pending := Cursor{Ranges: []Range{
		{From: from.AddDate(0, 6, 0), To: from.AddDate(0, 9, 0)}, {From: from.AddDate(0, 9, 0), To: from.AddDate(1, 0, 0)},
	}}
	gap, err := pending.PageLimitGap(request, time.Time{})
	if err != nil || !gap.From.Equal(from.AddDate(0, 6, 0)) || !gap.To.Equal(from.AddDate(1, 0, 0)) || !gap.Boundary {
		t.Errorf("PageLimitGap(narrowed) = %+v, %v; want only the pending ranges", gap, err)
	}
}

func TestCursor_EncodeHidesNarrowedPageFromOlderCollectors(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, cursor := range []Cursor{
		{Page: 3, Ranges: []Range{{From: from, To: from.AddDate(0, 1, 0)}}},
		{Page: 3, Probe: 503},
	} {
		encoded, err := cursor.Encode()
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		// Collectors that predate narrowing reject any cursor whose page is below 1.
		if !strings.Contains(encoded, `"page":0,`) {
			t.Errorf("encoded cursor %s keeps a page an older collector would read", encoded)
		}
		decoded, err := DecodeCursor(encoded)
		if err != nil || decoded.Page != 3 || decoded.NarrowedPage != 0 || decoded.Probe != cursor.Probe ||
			len(decoded.Ranges) != len(cursor.Ranges) {
			t.Errorf("DecodeCursor(%s) = %+v, %v; want page 3 and the same state", encoded, decoded, err)
		}
	}
	plain, err := Cursor{Page: 3}.Encode()
	if err != nil || !strings.Contains(plain, `"page":3,`) || strings.Contains(plain, "narrowed_page") {
		t.Errorf("Encode(plain) = %s, %v; want the page as before", plain, err)
	}
	if _, err := DecodeCursor(`{"repository":0,"page":0,"pages":0}`); err == nil {
		t.Error("DecodeCursor accepted page 0 without narrowing state")
	}
}

func TestCursor_NarrowUsesFloorForWindowWithoutStart(t *testing.T) {
	floor := time.Date(2008, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	cursor := Cursor{Page: 1}
	if _, _, err := cursor.Narrow(event.PageRequest{Window: event.Window{To: to}}, floor); err != nil {
		t.Fatalf("Narrow: %v", err)
	}
	if len(cursor.Ranges) != 2 || !cursor.Ranges[0].From.Equal(floor) || !cursor.Ranges[1].To.Equal(to) {
		t.Errorf("ranges = %+v, want halves of %v to %v", cursor.Ranges, floor, to)
	}
}

func TestScanProgress(t *testing.T) {
	repositories := []string{"org/c", "org/a", "org/b"}
	at := func(repository int) event.Page {
		cursor, err := Cursor{Repository: repository, Page: 1}.Encode()
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		return event.Page{NextCursor: cursor}
	}
	tests := []struct {
		name          string
		page          event.Page
		repositories  []string
		maxRepos      int
		wantCompleted int
		wantTotal     int
		wantCounted   bool
	}{
		{name: "second repository", page: at(1), repositories: repositories, maxRepos: 50, wantCompleted: 1, wantTotal: 3, wantCounted: true},
		{name: "finished", page: event.Page{Done: true}, repositories: repositories, maxRepos: 50, wantCompleted: 3, wantTotal: 3, wantCounted: true},
		{name: "total is the capped selection", page: at(1), repositories: repositories, maxRepos: 2, wantCompleted: 1, wantTotal: 2, wantCounted: true},
		{name: "never more than the total", page: at(9), repositories: repositories, maxRepos: 50, wantCompleted: 3, wantTotal: 3, wantCounted: true},
		{name: "no repositories reports a stage only", page: event.Page{Done: true}, maxRepos: 50},
		{name: "unreadable cursor reports a stage only", page: event.Page{NextCursor: "{"}, repositories: repositories, maxRepos: 50},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ScanProgress(tt.page, tt.repositories, tt.maxRepos)
			want := event.Progress{Stage: event.StageCommits, Completed: tt.wantCompleted, Total: tt.wantTotal, Counted: tt.wantCounted}
			if got == nil || *got != want {
				t.Errorf("ScanProgress = %+v, want %+v", got, want)
			}
		})
	}
}
