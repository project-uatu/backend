// SPDX-License-Identifier: Apache-2.0

package commit

import (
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
