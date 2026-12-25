// SPDX-License-Identifier: Apache-2.0

package gitlab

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
		{name: "account is resolved first", page: event.Page{NextCursor: `{"login":"jane"}`}, want: event.StageContributions},
		{name: "contributions", page: event.Page{NextCursor: `{"tasks":[{"kind":"merge_requests"},{"kind":"releases","project":"team/secret"}]}`}, want: event.StageContributions},
		{name: "releases", page: event.Page{NextCursor: `{"tasks":[{"kind":"releases","project":"team/secret"}]}`}, want: event.StageReleases},
		{name: "last page keeps the stage that finished", request: `{"tasks":[{"kind":"releases","project":"team/secret"}]}`,
			page: event.Page{NextCursor: `{"tasks":[]}`, Done: true}, want: event.StageReleases},
		{name: "page without a cursor uses the request", request: `{"tasks":[{"kind":"releases"}]}`, page: event.Page{Done: true}, want: event.StageReleases},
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
