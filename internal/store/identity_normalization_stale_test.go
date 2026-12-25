// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/identity"
)

func queueIdentityGeneration(t *testing.T, f identityNormalizationFixture, key string) IdentityOperation {
	t.Helper()
	var operation IdentityOperation
	_, err := f.s.ExecuteIdentityOperation(t.Context(), IdentityOperationInput{
		Kind: IdentityOperationClaim, PersonID: f.person.ID, IdempotencyKey: key, Request: json.RawMessage(`{}`),
	}, func(ctx context.Context, tx pgx.Tx, candidate *IdentityOperation) (json.RawMessage, error) {
		operation = *candidate
		if err := queueIdentityOperationRenormalization(ctx, tx, candidate, identity.KindLogin, "octocat", &f.forge.ID); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"ok":true}`), nil
	})
	if err != nil {
		t.Fatalf("ExecuteIdentityOperation(%s): %v", key, err)
	}
	return operation
}

func TestStoreIdentityNormalizationStaleGenerationCannotOverwriteNewer(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	first := queueIdentityGeneration(t, f, "generation-stale-1")
	claim, found, err := f.s.ClaimIdentityNormalizationJob(t.Context(), "worker-one", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob(first) = found %t, err %v", found, err)
	}
	second := queueIdentityGeneration(t, f, "generation-stale-2")
	if err := f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(stale): %v", err)
	}
	var status string
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT status FROM normalization_jobs WHERE raw_event_id = $1 AND normalizer_version = $2`,
		f.rawEventID, first.NormalizerVersion).Scan(&status); err != nil {
		t.Fatalf("load stale job: %v", err)
	}
	if status != "canceled" {
		t.Errorf("stale job status = %q, want canceled", status)
	}
	var pendingOperation, pendingVersion = uuid.Nil, 0
	if err := f.s.db.QueryRow(t.Context(), `
		SELECT identity_operation_id, pending_version FROM raw_event_normalization_state WHERE raw_event_id = $1`,
		f.rawEventID).Scan(&pendingOperation, &pendingVersion); err != nil {
		t.Fatalf("load pending state: %v", err)
	}
	if pendingOperation != second.ID || pendingVersion != second.NormalizerVersion {
		t.Errorf("pending generation = %s/%d, want %s/%d", pendingOperation, pendingVersion, second.ID, second.NormalizerVersion)
	}
	secondClaim, found, err := f.s.ClaimIdentityNormalizationJob(t.Context(), "worker-two", time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimIdentityNormalizationJob(second) = found %t, err %v", found, err)
	}
	if err := f.s.CompleteNormalization(t.Context(), secondClaim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatalf("CompleteNormalization(second): %v", err)
	}
}

func TestStoreIdentityNormalizationOrdinaryJobWaitsForPendingGeneration(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	if _, err := f.s.db.Exec(t.Context(), `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version) VALUES ($1, 1)`, f.rawEventID); err != nil {
		t.Fatalf("enqueue ordinary normalization: %v", err)
	}
	claim, found, err := f.s.ClaimNormalizationJob(t.Context(), "ordinary-worker", 1, time.Minute)
	if err != nil || !found {
		t.Fatalf("ClaimNormalizationJob = found %t, err %v", found, err)
	}
	queueIdentityGeneration(t, f, "generation-pending-ordinary")
	err = f.s.CompleteNormalization(t.Context(), claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}})
	if err == nil || !strings.Contains(err.Error(), "identity normalization pending") {
		t.Errorf("CompleteNormalization(ordinary) error = %v, want identity normalization pending", err)
	}
}
