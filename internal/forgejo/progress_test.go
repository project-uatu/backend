// SPDX-License-Identifier: Apache-2.0

package forgejo

import (
	"testing"

	"github.com/project-uatu/backend/internal/event"
)

func TestHistoryProgress(t *testing.T) {
	tests := []struct {
		name    string
		request string
		page    event.Page
		want    string
	}{
		{name: "feed", page: event.Page{NextCursor: `{"stage":"feed","page":2}`}, want: event.StageContributions},
		{name: "heatmap", page: event.Page{NextCursor: `{"stage":"heatmap"}`}, want: event.StageContributionCounts},
		{name: "last page keeps the stage that finished", request: `{"stage":"heatmap"}`,
			page: event.Page{NextCursor: `{"stage":"done"}`, Done: true}, want: event.StageContributionCounts},
		{name: "page without a cursor uses the request", request: `{"stage":"heatmap"}`, page: event.Page{Done: true}, want: event.StageContributionCounts},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := historyProgress(event.PageRequest{Cursor: tt.request}, tt.page)
			if got == nil || got.Stage != tt.want || got.Counted || got.Completed != 0 || got.Total != 0 {
				t.Errorf("historyProgress = %+v, want stage %q without counts", got, tt.want)
			}
		})
	}
}
