// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/identity"
)

type projectFixture struct {
	store          *Store
	gitHub, gitLab ForgeInstance
	alex, sam      assignedPerson
}

// newProjectFixture stores these projects, as contributors/events:
// github acme/tools 2/3, gitlab acme/tools 1/1, github acme/site 1/1,
// github beta/app 1/2.
func newProjectFixture(t *testing.T) projectFixture {
	t.Helper()
	s := testStore(t)
	gitHub := githubForge(t, s)
	gitLab, err := s.CreateForgeInstance(t.Context(), "gitlab", "https://gitlab.com")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	alex := newAssignedPerson(t, s, gitHub, "Alex Rivera", "arivera")
	sam := newAssignedPerson(t, s, gitHub, "Sam Chen", "schen")
	removed := newAssignedPerson(t, s, gitHub, "Removed", "removed")
	saveLinkedEvent(t, s, gitHub, "shared", "acme/tools", alex.as("author"), sam.as("co_author"))
	saveLinkedEvent(t, s, gitHub, "two-roles", "acme/tools", sam.as("author"), sam.as("reviewer"))
	saveLinkedEvent(t, s, gitHub, "tools", "acme/tools", sam.as("author"))
	saveLinkedEvent(t, s, gitLab, "tools", "acme/tools", alex.as("author"))
	saveLinkedEvent(t, s, gitHub, "site", "acme/site", alex.as("author"))
	saveLinkedEvent(t, s, gitHub, "app-one", "beta/app", sam.as("author"))
	saveLinkedEvent(t, s, gitHub, "app-two", "beta/app", sam.as("author"))
	saveLinkedEvent(t, s, gitHub, "no-project", "", sam.as("author"))
	superseded := saveLinkedEvent(t, s, gitHub, "old", "acme/old", sam.as("author"))
	if _, err := s.db.Exec(t.Context(), "UPDATE normalized_events SET is_current = false WHERE id = $1", superseded); err != nil {
		t.Fatalf("supersede event: %v", err)
	}
	saveLinkedEvent(t, s, gitHub, "removed", "removed/project", removed.as("author"))
	if err := s.UpdatePersonIdentifiers(t.Context(), removed.person.ID, gitHub.ID, nil,
		[]APIIdentity{{Kind: identity.KindLogin, Value: "removed"}}); err != nil {
		t.Fatalf("UpdatePersonIdentifiers(remove): %v", err)
	}
	return projectFixture{store: s, gitHub: gitHub, gitLab: gitLab, alex: alex, sam: sam}
}

func projectNames(projects []OrganizationProject) []string {
	names := make([]string, 0, len(projects))
	for _, item := range projects {
		names = append(names, item.Forge+"/"+item.Project)
	}
	return names
}

func TestStore_OrganizationProjectsCountsSharedEventsOnce(t *testing.T) {
	fixture := newProjectFixture(t)
	page, err := fixture.store.OrganizationProjects(t.Context(), OrganizationProjectFilter{
		Sort: SortByContributors, Descending: true, Limit: 10,
	})
	if err != nil {
		t.Fatalf("OrganizationProjects: %v", err)
	}
	if page.Total != 4 || page.HasMore || len(page.Projects) != 4 {
		t.Fatalf("OrganizationProjects = %+v, want four projects", page)
	}
	alex, sam := "Alex Rivera", "Sam Chen"
	want := OrganizationProject{
		Forge: "github.com", Project: "acme/tools", EventCount: 3, ContributorCount: 2,
		Contributors: []ProjectContributor{
			{ID: fixture.sam.person.ID, DisplayName: &sam, EventCount: 3},
			{ID: fixture.alex.person.ID, DisplayName: &alex, EventCount: 1},
		},
	}
	if got := page.Projects[0]; !reflect.DeepEqual(got, want) {
		t.Errorf("OrganizationProjects first = %+v, want %+v", got, want)
	}
}

func TestStore_OrganizationProjectsSortsAndPaginates(t *testing.T) {
	fixture := newProjectFixture(t)
	const tools, labTools, site, app = "github.com/acme/tools", "gitlab.com/acme/tools", "github.com/acme/site", "github.com/beta/app"
	tests := []struct {
		sort       ProjectSort
		descending bool
		want       []string
	}{
		{SortByContributors, true, []string{tools, site, labTools, app}},
		{SortByContributors, false, []string{site, labTools, app, tools}},
		{SortByEvents, true, []string{tools, app, site, labTools}},
		{SortByEvents, false, []string{site, labTools, app, tools}},
		{SortByProject, false, []string{site, tools, labTools, app}},
		{SortByProject, true, []string{app, tools, labTools, site}},
	}
	for _, tt := range tests {
		for limit := 1; limit <= 4; limit++ {
			t.Run(fmt.Sprintf("%s descending=%t limit=%d", tt.sort, tt.descending, limit), func(t *testing.T) {
				filter := OrganizationProjectFilter{Sort: tt.sort, Descending: tt.descending, Limit: limit}
				var got []string
				for range len(tt.want) + 1 {
					page, err := fixture.store.OrganizationProjects(t.Context(), filter)
					if err != nil {
						t.Fatalf("OrganizationProjects: %v", err)
					}
					if page.Total != 4 {
						t.Errorf("OrganizationProjects total = %d, want 4", page.Total)
					}
					got = append(got, projectNames(page.Projects)...)
					if !page.HasMore {
						break
					}
					last := page.Projects[len(page.Projects)-1]
					filter.After = &OrganizationProjectCursor{Project: last.Project, Forge: last.Forge}
					switch tt.sort {
					case SortByContributors:
						filter.After.Count = last.ContributorCount
					case SortByEvents:
						filter.After.Count = last.EventCount
					}
				}
				if !reflect.DeepEqual(got, tt.want) {
					t.Errorf("OrganizationProjects pages = %v, want %v", got, tt.want)
				}
			})
		}
	}
}

func TestStore_OrganizationProjectsSearch(t *testing.T) {
	fixture := newProjectFixture(t)
	tests := []struct {
		search string
		want   []string
	}{
		{"SITE", []string{"github.com/acme/site"}},
		{"chen", []string{"github.com/acme/tools", "github.com/beta/app"}},
		{"arivera", []string{"github.com/acme/site", "github.com/acme/tools", "gitlab.com/acme/tools"}},
		{"%", []string{}},
		{"removed", []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.search, func(t *testing.T) {
			page, err := fixture.store.OrganizationProjects(t.Context(), OrganizationProjectFilter{
				Search: tt.search, Sort: SortByProject, Limit: 10,
			})
			if err != nil {
				t.Fatalf("OrganizationProjects(%q): %v", tt.search, err)
			}
			if got := projectNames(page.Projects); !reflect.DeepEqual(got, tt.want) || page.Total != int64(len(tt.want)) {
				t.Errorf("OrganizationProjects(%q) = %v, total %d; want %v", tt.search, got, page.Total, tt.want)
			}
			for _, item := range page.Projects {
				if item.Forge == "github.com" && item.Project == "acme/tools" && item.ContributorCount != 2 {
					t.Errorf("OrganizationProjects(%q) contributors = %d, want full total 2", tt.search, item.ContributorCount)
				}
			}
		})
	}
}

func TestStore_OrganizationProjectsHandlesEmptyResults(t *testing.T) {
	s := testStore(t)
	page, err := s.OrganizationProjects(t.Context(), OrganizationProjectFilter{Sort: SortByEvents, Descending: true, Limit: 1})
	if err != nil || page.Projects == nil || len(page.Projects) != 0 || page.Total != 0 || page.HasMore {
		t.Errorf("OrganizationProjects(empty) = %+v, %v; want an empty page", page, err)
	}
	if _, err := s.OrganizationProjects(t.Context(), OrganizationProjectFilter{Sort: "name", Limit: 1}); err == nil {
		t.Error("OrganizationProjects(unknown sort) error = nil, want error")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	if _, err := s.OrganizationProjects(ctx, OrganizationProjectFilter{Sort: SortByEvents, Limit: 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("OrganizationProjects(expired) error = %v, want deadline exceeded", err)
	}
}

func TestStore_ProjectContributorsRankAndPaginate(t *testing.T) {
	s := testStore(t)
	forge := githubForge(t, s)
	events := make(map[uuid.UUID]int64)
	for i := range 12 {
		person := newAssignedPerson(t, s, forge, fmt.Sprintf("Person %d", i), fmt.Sprintf("person%d", i))
		for j := range i/3 + 1 {
			saveLinkedEvent(t, s, forge, fmt.Sprintf("%d-%d", i, j), "acme/tools", person.as("author"))
		}
		events[person.person.ID] = int64(i/3 + 1)
	}
	page, err := s.OrganizationProjects(t.Context(), OrganizationProjectFilter{Sort: SortByContributors, Descending: true, Limit: 1})
	if err != nil {
		t.Fatalf("OrganizationProjects: %v", err)
	}
	preview := page.Projects[0]
	if preview.ContributorCount != 12 || len(preview.Contributors) != contributorPreviewSize {
		t.Fatalf("OrganizationProjects preview = %d of %d, want 10 of 12", len(preview.Contributors), preview.ContributorCount)
	}
	var all []ProjectContributor
	var after *ProjectContributorCursor
	for {
		contributors, hasMore, err := s.ProjectContributors(t.Context(), "github.com", "acme/tools", after, 5)
		if err != nil {
			t.Fatalf("ProjectContributors: %v", err)
		}
		all = append(all, contributors...)
		if !hasMore {
			break
		}
		last := contributors[len(contributors)-1]
		after = &ProjectContributorCursor{EventCount: last.EventCount, PersonID: last.ID}
	}
	if len(all) != 12 || !reflect.DeepEqual(all[:contributorPreviewSize], preview.Contributors) {
		t.Errorf("ProjectContributors = %+v, want 12 people starting with the preview %+v", all, preview.Contributors)
	}
	for i, item := range all {
		if item.EventCount != events[item.ID] {
			t.Errorf("ProjectContributors(%s) events = %d, want %d", item.ID, item.EventCount, events[item.ID])
		}
		if i > 0 && item.EventCount > all[i-1].EventCount {
			t.Errorf("ProjectContributors order = %+v, want most events first", all)
		}
	}
	for _, unknown := range [][2]string{{"gitlab.com", "acme/tools"}, {"github.com", "acme/none"}} {
		if _, _, err := s.ProjectContributors(t.Context(), unknown[0], unknown[1], nil, 5); !errors.Is(err, ErrNotFound) {
			t.Errorf("ProjectContributors(%v) error = %v, want ErrNotFound", unknown, err)
		}
	}
}
