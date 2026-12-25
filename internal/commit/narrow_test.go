// SPDX-License-Identifier: Apache-2.0

package commit

import (
	"errors"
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

func TestCursor_NarrowAfterFailureStopsAtPageBudget(t *testing.T) {
	from := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	request := event.PageRequest{Window: event.Window{From: from, To: from.AddDate(4, 0, 0)}}
	cursor := Cursor{Page: 1}
	for failure := 1; failure <= 3; failure++ {
		gaps, finished, err := cursor.NarrowAfterFailure(request, time.Time{}, 3)
		if err != nil {
			t.Fatalf("NarrowAfterFailure: %v", err)
		}
		if failure < 3 && (finished || len(gaps) != 0) {
			t.Fatalf("failure %d = %+v, finished %t; want narrowing to continue", failure, gaps, finished)
		}
		if failure == 3 && (!finished || len(gaps) != 1 || !strings.Contains(gaps[0].Reason, "page limit") ||
			!gaps[0].From.Equal(from)) {
			t.Fatalf("failure 3 = %+v, finished %t; want the page-limit gap for the whole window", gaps, finished)
		}
	}
}

func TestDecodeCursor_rejectsInvalidRange(t *testing.T) {
	if _, err := DecodeCursor(`{"page":1,"ranges":[{"from":"2024-02-01T00:00:00Z","to":"2024-01-01T00:00:00Z"}]}`); err == nil {
		t.Error("DecodeCursor accepted a range that ends before it starts")
	}
}

func TestCursor_DecideFailure(t *testing.T) {
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	long := []Range{{From: from, To: from.AddDate(1, 0, 0)}}
	short := []Range{{From: from, To: from.AddDate(0, 0, 20)}}
	zero := 0
	down, gone := errors.New("forge returned HTTP 502"), errors.New("forge returned HTTP 404")
	tests := []struct {
		name        string
		cursor      Cursor
		failures    int
		paused      bool
		probeStatus int
		probeErr    error
		want        FailureDecision
		wantProbe   bool
	}{
		{name: "first failures retry", failures: FailureRetries - 1, want: RetryFailure},
		{name: "repeated failure narrows a reachable repository", failures: FailureRetries, want: NarrowFailure, wantProbe: true},
		{name: "repeated failure retries during an outage", failures: FailureRetries, probeStatus: 502, probeErr: down,
			want: RetryFailure, wantProbe: true},
		{name: "repeated failure skips a removed repository", failures: FailureRetries, probeStatus: 404, probeErr: gone,
			want: SkipUnavailable, wantProbe: true},
		{name: "requested pause retries without a probe", failures: FailureRetries, paused: true, want: RetryFailure},
		{name: "long degraded range narrows without a probe", cursor: Cursor{Ranges: long}, want: NarrowFailure},
		{name: "short degraded range probes before its gap", cursor: Cursor{Ranges: short}, want: NarrowFailure, wantProbe: true},
		{name: "short degraded range retries during an outage", cursor: Cursor{Ranges: short}, probeStatus: 502,
			probeErr: down, want: RetryFailure, wantProbe: true},
		{name: "page budget probes before its gap", cursor: Cursor{Ranges: long, Pages: 9}, want: NarrowFailure, wantProbe: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var report event.FetchReport
			if tt.paused {
				report.RateLimitRemaining = &zero
			}
			var probed bool
			cursor := tt.cursor
			got, status := cursor.DecideFailure(event.PageRequest{CursorFailures: tt.failures}, 10, &report,
				func() (int, error) {
					probed = true
					return tt.probeStatus, tt.probeErr
				})
			if got != tt.want || probed != tt.wantProbe {
				t.Errorf("DecideFailure = %d, probed %t; want %d, probed %t", got, probed, tt.want, tt.wantProbe)
			}
			if got == SkipUnavailable && status != tt.probeStatus {
				t.Errorf("status = %d, want the probe's %d", status, tt.probeStatus)
			}
			extra := 0
			if tt.wantProbe {
				extra = 1
			}
			if report.Requests != extra || cursor.Pages != tt.cursor.Pages+extra {
				t.Errorf("requests = %d, pages = %d; want the probe counted once in both", report.Requests, cursor.Pages)
			}
		})
	}
}

func TestCursor_NarrowAfterFailureCountsEarlierRetries(t *testing.T) {
	from := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	request := event.PageRequest{Window: event.Window{From: from, To: from.AddDate(4, 0, 0)}, CursorFailures: 2}
	cursor := Cursor{Page: 1}
	if _, _, err := cursor.NarrowAfterFailure(request, time.Time{}, 20); err != nil {
		t.Fatalf("NarrowAfterFailure: %v", err)
	}
	if cursor.Pages != 3 {
		t.Errorf("pages = %d, want the failed request and its two retries", cursor.Pages)
	}
}
