// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func TestNormalizeRawEventActors_values(t *testing.T) {
	forgeID := uuid.New()
	actor := func(kind identity.Kind, value string, forge *uuid.UUID) event.Actor {
		return event.Actor{Key: event.ActorKey{
			IdentityKey: identity.Key{Kind: kind, Value: value}, ForgeInstanceID: forge,
		}, Role: "author"}
	}
	tests := []struct {
		name     string
		provider string
		actors   []event.Actor
		want     []string
		wantErr  bool
	}{
		{
			name: "malformed email", provider: "github",
			actors:  []event.Actor{actor(identity.KindEmail, "dev@", nil)},
			wantErr: true,
		},
		{
			name: "malformed login", provider: "forgejo",
			actors:  []event.Actor{actor(identity.KindLogin, "bad login", &forgeID)},
			wantErr: true,
		},
		{
			name: "unsupported login provider", provider: "unknown",
			actors:  []event.Actor{actor(identity.KindLogin, "octocat", &forgeID)},
			wantErr: true,
		},
		{
			name: "valid canonical values", provider: "forgejo",
			actors: []event.Actor{
				actor(identity.KindLogin, "Codeberg", &forgeID),
				actor(identity.KindEmail, "Dev@EXAMPLE.COM", nil),
				actor(identity.KindAccountID, "GhID-AbC", &forgeID),
			},
			want: []string{"codeberg", "Dev@example.com", "GhID-AbC"},
		},
		{
			name: "valid GitHub login", provider: "github",
			actors: []event.Actor{actor(identity.KindLogin, "OctoCat", &forgeID)},
			want:   []string{"octocat"},
		},
		{
			name: "valid GitLab login", provider: "gitlab",
			actors: []event.Actor{actor(identity.KindLogin, "GitLabUser", &forgeID)},
			want:   []string{"gitlabuser"},
		},
		{
			name: "global email ignores provider", provider: "unknown",
			actors: []event.Actor{actor(identity.KindEmail, "Dev@EXAMPLE.COM", nil)},
			want:   []string{"Dev@example.com"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeRawEventActors(tt.provider, tt.actors)
			if (err != nil) != tt.wantErr {
				t.Errorf("NormalizeRawEventActors() error = %v, wantErr %t", err, tt.wantErr)
			}
			if err == nil && !slices.Equal(got, tt.want) {
				t.Errorf("NormalizeRawEventActors() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestStore_collectionPageRollsBackInvalidActor(t *testing.T) {
	tests := []struct {
		name       string
		provider   string
		invalidKey identity.Key
	}{
		{
			name: "malformed email", provider: "forgejo",
			invalidKey: identity.Key{Kind: identity.KindEmail, Value: "dev@"},
		},
		{
			name: "unsupported login provider", provider: "unknown",
			invalidKey: identity.Key{Kind: identity.KindLogin, Value: "octocat"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, claim, forge := newActorValidationClaim(t, tt.provider)
			validActor := event.Actor{Key: event.ActorKey{
				IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "dev@example.com"},
			}, Role: "author"}
			invalidActor := event.Actor{Key: event.ActorKey{IdentityKey: tt.invalidKey}, Role: "author"}
			if tt.invalidKey.Kind != identity.KindEmail {
				invalidActor.Key.ForgeInstanceID = &forge.ID
			}
			page := event.Page{
				Events: []event.RawEvent{
					actorValidationRaw(forge.ID, "valid", validActor),
					actorValidationRaw(forge.ID, "invalid", invalidActor),
				},
				NextCursor: "next",
			}
			if _, err := s.PersistCollectionPage(t.Context(), claim, page, event.FetchReport{}, true, 1, uuid.Nil); err == nil {
				t.Fatal("PersistCollectionPage() error = nil, want actor normalization failure")
			}
			if got := countRows(t, s, "SELECT count(*) FROM raw_events WHERE forge_instance_id = $1", forge.ID); got != 0 {
				t.Errorf("raw events after failed page = %d, want 0", got)
			}
			if got := countRows(t, s, "SELECT count(*) FROM raw_event_actor_keys"); got != 0 {
				t.Errorf("indexed actors after failed page = %d, want 0", got)
			}
			if got := countRows(t, s, "SELECT count(*) FROM normalization_jobs"); got != 0 {
				t.Errorf("normalization jobs after failed page = %d, want 0", got)
			}
			if got := countRows(t, s, "SELECT count(*) FROM checkpoints WHERE person_id = $1", claim.PersonID); got != 0 {
				t.Errorf("checkpoints after failed page = %d, want 0", got)
			}
		})
	}
}

func TestStore_collectionPageRejectsCrossForgeActor(t *testing.T) {
	s, claim, forge := newActorValidationClaim(t, "github")
	other, err := s.CreateForgeInstance(t.Context(), "gitlab", "https://other.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance(other): %v", err)
	}
	raw := actorValidationRaw(forge.ID, "cross-forge", event.Actor{Key: event.ActorKey{
		IdentityKey:     identity.Key{Kind: identity.KindAccountID, Value: "42"},
		ForgeInstanceID: &other.ID,
	}, Role: "author"})
	if _, err := s.PersistCollectionPage(t.Context(), claim,
		event.Page{Events: []event.RawEvent{raw}, NextCursor: "next"},
		event.FetchReport{}, true, 1, uuid.Nil); err == nil {
		t.Fatal("PersistCollectionPage() error = nil, want cross-forge actor rejection")
	}
	if got := countRows(t, s, "SELECT count(*) FROM raw_events WHERE forge_instance_id = $1", forge.ID); got != 0 {
		t.Errorf("raw events after cross-forge rejection = %d, want 0", got)
	}
}

func TestStore_collectionPagePreservesRawActorsAndIndexesCanonicalValues(t *testing.T) {
	s, claim, forge := newActorValidationClaim(t, "forgejo")
	raw := actorValidationRaw(forge.ID, "canonical", event.Actor{Key: event.ActorKey{
		IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "Codeberg"},
		ForgeInstanceID: &forge.ID,
	}, Role: "author"}, event.Actor{Key: event.ActorKey{
		IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "Dev@EXAMPLE.COM"},
	}, Role: "reviewer"})
	if _, err := s.PersistCollectionPage(t.Context(), claim,
		event.Page{Events: []event.RawEvent{raw}, NextCursor: "next"},
		event.FetchReport{}, true, 1, uuid.Nil); err != nil {
		t.Fatalf("PersistCollectionPage(): %v", err)
	}

	var stored []event.Actor
	if err := s.db.QueryRow(t.Context(), "SELECT actor_keys FROM raw_events WHERE external_id = $1", raw.ExternalID).Scan(&stored); err != nil {
		t.Fatalf("load raw actors: %v", err)
	}
	if len(stored) != 2 {
		t.Fatalf("stored raw actors = %+v, want two actors", stored)
	}
	if stored[0].Key.IdentityKey.Value != "Codeberg" || stored[1].Key.IdentityKey.Value != "Dev@EXAMPLE.COM" {
		t.Errorf("stored raw actors = %+v, want original values preserved", stored)
	}
	if stored[0].Key.ForgeInstanceID == nil || *stored[0].Key.ForgeInstanceID != forge.ID || stored[1].Key.ForgeInstanceID != nil {
		t.Errorf("stored actor scopes = %+v, want same-forge login and global email", stored)
	}
	if got := countRows(t, s, `
		SELECT count(*) FROM raw_event_actor_keys
		WHERE kind = 'login' AND normalized_value = 'codeberg' AND forge_instance_id = $1`, forge.ID); got != 1 {
		t.Errorf("canonical login index rows = %d, want 1", got)
	}
	if got := countRows(t, s, `
		SELECT count(*) FROM raw_event_actor_keys
		WHERE kind = 'email' AND normalized_value = 'Dev@example.com' AND forge_instance_id = $1`, uuid.Nil); got != 1 {
		t.Errorf("canonical email index rows = %d, want 1", got)
	}
}

func newActorValidationClaim(t *testing.T, provider string) (*Store, JobClaim, ForgeInstance) {
	t.Helper()
	s := testStore(t)
	ctx := t.Context()
	person, err := s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson: %v", err)
	}
	forge, err := s.CreateForgeInstance(ctx, provider, "https://forge.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	if _, err := s.EnqueueCollectionJob(ctx, CollectionJobInput{
		PersonID: person.ID, ForgeInstanceID: forge.ID, SourceKey: "forge",
		Window: event.Window{To: time.Now().UTC()},
	}); err != nil {
		t.Fatalf("EnqueueCollectionJob: %v", err)
	}
	claim, found, err := s.ClaimCollectionJob(ctx, "worker", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimCollectionJob = found %t, err %v; want true, nil", found, err)
	}
	return s, claim, forge
}

func actorValidationRaw(forgeID uuid.UUID, externalID string, actors ...event.Actor) event.RawEvent {
	return event.RawEvent{
		ForgeInstanceID: forgeID, Source: "forge", ExternalID: externalID, Kind: "change",
		Payload: json.RawMessage(`{"id":1}`), PayloadSchemaVersion: 1, Actors: actors,
	}
}
