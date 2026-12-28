// SPDX-License-Identifier: Apache-2.0

package gitlab

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func TestCommitConnector_reportsCappedTraversedRepositories(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id":9,"path_with_namespace":"team/app","visibility":"private"}`))
	}))
	defer server.Close()
	connector, err := NewCommitConnector(Options{APIURL: server.URL, HTTPClient: server.Client()}, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	request := event.PageRequest{
		ForgeInstanceID: uuid.New(), Source: CommitSource, PageSize: 100,
		KnownRepositories: []string{"team/c", "team/a", "team/b"},
		IdentityKeys: []event.ActorKey{{
			IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "writer@example.com"},
		}},
		Window: event.Window{
			From: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
			To:   time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC),
		},
	}
	for range 10 {
		page, report, err := connector.FetchPage(t.Context(), request)
		if err != nil {
			t.Fatalf("FetchPage() error = %v", err)
		}
		if page.Done {
			want := []string{"team/a", "team/b"}
			if !reflect.DeepEqual(report.TraversedRepositories, want) {
				t.Errorf("traversed repositories = %v, want %v", report.TraversedRepositories, want)
			}
			return
		}
		if page.NextCursor == "" {
			t.Fatal("incomplete page has no cursor")
		}
		request.Cursor = page.NextCursor
	}
	t.Fatal("commit scan did not finish")
}
