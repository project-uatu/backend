// SPDX-License-Identifier: Apache-2.0

package github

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
		{name: "account is resolved first", page: event.Page{NextCursor: `{"login":"octocat"}`}, want: event.StageAccount},
		{name: "discovery", page: event.Page{NextCursor: `{"stage":"discover","repos":["org/secret"]}`}, want: event.StageContributions},
		{name: "releases", page: event.Page{NextCursor: `{"stage":"releases","tasks":[{"kind":"releases","repo":"org/secret"}]}`}, want: event.StageReleases},
		{name: "counts", page: event.Page{NextCursor: `{"stage":"counts"}`}, want: event.StageContributionCounts},
		{name: "last page keeps the stage that finished", request: `{"stage":"counts"}`,
			page: event.Page{NextCursor: `{"stage":"counts","tasks":[]}`, Done: true}, want: event.StageContributionCounts},
		{name: "page without a cursor uses the request", request: `{"stage":"releases"}`, page: event.Page{Done: true}, want: event.StageReleases},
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
