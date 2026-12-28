// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"
)

func TestRecoveryFenceOnExistingPool(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	if err := s.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate the change that pg_restore makes, with a pool still open.
	if _, err := s.db.Exec(ctx, `REFRESH MATERIALIZED VIEW privacy_database_instance`); err != nil {
		t.Fatal(err)
	}
	if err := s.Ready(ctx); !errors.Is(err, ErrRecoveryFenced) {
		t.Fatalf("readiness after replacement: %v", err)
	}
	if _, _, err := s.ClaimCollectionJob(ctx, "worker", time.Minute); !errors.Is(err, ErrRecoveryFenced) {
		t.Fatalf("worker after replacement: %v", err)
	}
	if _, err := s.CreatePerson(ctx, nil); !errors.Is(err, ErrRecoveryFenced) {
		t.Fatalf("write after replacement: %v", err)
	}
}
