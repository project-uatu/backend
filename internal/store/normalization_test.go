// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/normalizer"
)

func TestStore_CompleteNormalization_marksInvalidActionsPermanent(t *testing.T) {
	s := &Store{}
	err := s.CompleteNormalization(t.Context(), NormalizationClaim{}, []event.Action{{}})
	if !errors.Is(err, normalizer.ErrPermanent) {
		t.Errorf("CompleteNormalization(invalid action) error = %v, want ErrPermanent", err)
	}
}

func TestStore_RetryNormalizationJob_stopsAtAttemptLimit(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	forge, err := s.CreateForgeInstance(ctx, "forgejo", "https://forge.example")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	rawEventID, err := s.SaveRawEvent(ctx, RawEventInput{
		ForgeInstanceID: forge.ID, ExternalID: "event-1", Kind: "change",
		Payload: json.RawMessage(`{}`), PayloadSchemaVersion: 1,
	})
	if err != nil {
		t.Fatalf("SaveRawEvent: %v", err)
	}
	if _, err := s.db.Exec(ctx, `
		INSERT INTO normalization_jobs (raw_event_id, normalizer_version, max_attempts)
		VALUES ($1, 1, 2)`, rawEventID); err != nil {
		t.Fatalf("enqueue normalization job: %v", err)
	}

	claim, found, err := s.ClaimNormalizationJob(ctx, "worker-one", 1, time.Minute)
	if err != nil || !found || claim.Attempts != 1 {
		t.Fatalf("ClaimNormalizationJob(first) = %+v, %t, %v; want attempt 1", claim, found, err)
	}
	if err := s.RetryNormalizationJob(ctx, claim, errors.New("temporary failure"), time.Now().UTC().Add(time.Minute)); err != nil {
		t.Fatalf("RetryNormalizationJob(first): %v", err)
	}
	var status string
	if err := s.db.QueryRow(ctx, `
		SELECT status FROM normalization_jobs WHERE raw_event_id = $1 AND normalizer_version = 1`, rawEventID).Scan(&status); err != nil {
		t.Fatalf("load first retry status: %v", err)
	}
	if status != "queued" {
		t.Errorf("status after first retry = %q, want queued", status)
	}
	if _, err := s.db.Exec(ctx, `
		UPDATE normalization_jobs SET retry_at = now() - interval '1 second'
		WHERE raw_event_id = $1 AND normalizer_version = 1`, rawEventID); err != nil {
		t.Fatalf("make retry due: %v", err)
	}

	claim, found, err = s.ClaimNormalizationJob(ctx, "worker-two", 1, time.Minute)
	if err != nil || !found || claim.Attempts != 2 {
		t.Fatalf("ClaimNormalizationJob(second) = %+v, %t, %v; want attempt 2", claim, found, err)
	}
	if err := s.RetryNormalizationJob(ctx, claim, errors.New("temporary failure"), time.Now().UTC().Add(time.Minute)); err != nil {
		t.Fatalf("RetryNormalizationJob(second): %v", err)
	}
	var retryAt *time.Time
	var lastError string
	if err := s.db.QueryRow(ctx, `
		SELECT status, retry_at, last_error FROM normalization_jobs
		WHERE raw_event_id = $1 AND normalizer_version = 1`, rawEventID).Scan(&status, &retryAt, &lastError); err != nil {
		t.Fatalf("load exhausted normalization job: %v", err)
	}
	if status != "failed" || retryAt != nil {
		t.Errorf("exhausted job = status %q, retry_at %v; want failed, nil", status, retryAt)
	}
	if lastError != "temporary failure" {
		t.Errorf("last error = %q, want temporary failure", lastError)
	}
	if _, found, err := s.ClaimNormalizationJob(ctx, "worker-three", 1, time.Minute); err != nil || found {
		t.Errorf("ClaimNormalizationJob(exhausted) = found %t, err %v; want false, nil", found, err)
	}
}
