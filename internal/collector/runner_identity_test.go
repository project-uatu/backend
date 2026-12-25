// SPDX-License-Identifier: Apache-2.0

package collector

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/store"
)

type identityRunnerStore struct {
	runnerStore
	identityClaim store.NormalizationClaim
	identityCalls int
}

func (s *identityRunnerStore) ClaimIdentityNormalizationJob(context.Context, string, time.Duration) (store.NormalizationClaim, bool, error) {
	s.identityCalls++
	if s.identityClaim.RawEventID == uuid.Nil {
		return store.NormalizationClaim{}, false, nil
	}
	claim := s.identityClaim
	s.identityClaim = store.NormalizationClaim{}
	return claim, true, nil
}

func TestRunnerRunOnceClaimsIdentityNormalizationGeneration(t *testing.T) {
	storeStub := &identityRunnerStore{identityClaim: store.NormalizationClaim{
		RawEventID: uuid.New(), NormalizerVersion: 1000,
		Event: event.RawEvent{Source: "test", Kind: "change"},
	}}
	runner := newTestRunner(t, storeStub, nil, normalizerFunc(func(event.RawEvent) ([]event.Action, error) {
		return nil, nil
	}))
	worked, err := runner.RunOnce(t.Context())
	if err != nil || !worked {
		t.Fatalf("RunOnce() = %t, %v; want true, nil", worked, err)
	}
	if storeStub.identityCalls != 1 || storeStub.completed != 1 {
		t.Errorf("identity calls/completions = %d/%d, want 1/1", storeStub.identityCalls, storeStub.completed)
	}
}
