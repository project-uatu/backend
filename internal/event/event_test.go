// SPDX-License-Identifier: Apache-2.0

package event

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/identity"
)

func TestPageRequest_BoundedPageSize(t *testing.T) {
	for _, tt := range []struct {
		name                   string
		cursor                 string
		requested, saved, want int
	}{
		{"small", "", 3, 0, 3},
		{"capped", "", 500, 0, 100},
		{"legacy", "resume", 500, 0, 100},
		{"stable offsets", "resume", 100, 3, 3},
		{"smaller budget", "resume", 2, 3, 0},
		{"invalid cursor", "resume", 100, -1, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := PageRequest{Cursor: tt.cursor, PageSize: tt.requested}
			got, err := r.BoundedPageSize(tt.saved, 100)
			if got != tt.want || (err != nil) != (tt.want == 0) {
				t.Errorf("BoundedPageSize = %d, %v; want %d (zero on error)", got, err, tt.want)
			}
		})
	}
}

func TestPageRequest_Validate(t *testing.T) {
	for _, tt := range []struct {
		name    string
		request PageRequest
		wantErr bool
	}{
		{
			name: "valid unbounded history",
			request: PageRequest{
				PersonID: uuid.New(), ForgeInstanceID: uuid.New(), Source: "github",
				PageSize: 100,
			},
		},
		{
			name: "invalid page size",
			request: PageRequest{
				PersonID: uuid.New(), ForgeInstanceID: uuid.New(), Source: "github",
				PageSize: 501,
			},
			wantErr: true,
		},
		{
			name: "reversed interval",
			request: PageRequest{
				PersonID: uuid.New(), ForgeInstanceID: uuid.New(), Source: "github",
				PageSize: 100,
				Window: Window{
					From: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
					To:   time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
				},
			},
			wantErr: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.request.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("PageRequest.Validate() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

func TestRawEvent_Validate_checksInstanceAndPayload(t *testing.T) {
	instance := uuid.New()
	event := RawEvent{
		ForgeInstanceID: instance, Source: "github", ExternalID: "issue:1",
		Kind: "issue", Payload: json.RawMessage(`{"id":1}`), PayloadSchemaVersion: 1,
		Actors: []Actor{{
			Key:  ActorKey{IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "dev@example.com"}},
			Role: "author",
		}},
	}
	if err := event.Validate(instance); err != nil {
		t.Fatalf("RawEvent.Validate() error = %v, want nil", err)
	}
	if err := event.Validate(uuid.New()); err == nil {
		t.Error("RawEvent.Validate(other instance) error = nil, want error")
	}
	event.Payload = json.RawMessage(`not-json`)
	if err := event.Validate(instance); err == nil {
		t.Error("RawEvent.Validate(invalid payload) error = nil, want error")
	}
}

func TestActorKey_Validate_requiresForgeScope(t *testing.T) {
	key := ActorKey{IdentityKey: identity.Key{Kind: identity.KindLogin, Value: "octocat"}}
	if err := key.Validate(); err == nil {
		t.Fatal("ActorKey.Validate(login without instance) error = nil, want error")
	}
	instance := uuid.New()
	key.ForgeInstanceID = &instance
	if err := key.Validate(); err != nil {
		t.Fatalf("ActorKey.Validate(scoped login) error = %v, want nil", err)
	}
}

func TestRawEvent_Validate_checksActorForgeScope(t *testing.T) {
	forgeID, otherID := uuid.New(), uuid.New()
	tests := []struct {
		name    string
		key     ActorKey
		wantErr bool
	}{
		{
			name: "same forge login",
			key: ActorKey{
				IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "OctoCat"},
				ForgeInstanceID: &forgeID,
			},
		},
		{
			name: "cross forge login",
			key: ActorKey{
				IdentityKey:     identity.Key{Kind: identity.KindLogin, Value: "OctoCat"},
				ForgeInstanceID: &otherID,
			},
			wantErr: true,
		},
		{
			name: "global email",
			key: ActorKey{
				IdentityKey: identity.Key{Kind: identity.KindEmail, Value: "Dev@EXAMPLE.COM"},
			},
		},
		{
			name: "scoped email",
			key: ActorKey{
				IdentityKey:     identity.Key{Kind: identity.KindEmail, Value: "dev@example.com"},
				ForgeInstanceID: &forgeID,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := RawEvent{
				ForgeInstanceID: forgeID, Source: "github", ExternalID: "issue:1", Kind: "issue",
				Payload: json.RawMessage(`{"id":1}`), PayloadSchemaVersion: 1,
				Actors: []Actor{{Key: tt.key, Role: "author"}},
			}
			err := raw.Validate(forgeID)
			if (err != nil) != tt.wantErr {
				t.Errorf("RawEvent.Validate() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}
