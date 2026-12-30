// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
)

// Exercise the derived stage in isolation with a test-controlled page size.
func runDerivedDrill(t *testing.T, f identityNormalizationFixture, key string, version int64, limit int) (string, bool, error) {
	t.Helper()
	return runCleanupDrill(t, f, key, version, limit, "derived", cleanupDerivedTx)
}

type cleanupStage func(context.Context, pgx.Tx, *IdentityOperation, int64, int) (string, error)

func runCleanupDrill(t *testing.T, f identityNormalizationFixture, key string, version int64, limit int, stage string, cleanup cleanupStage) (string, bool, error) {
	t.Helper()
	request, err := json.Marshal(DeletionCheckRequest{ExpectedVersion: version, Reason: "disposable " + stage + " drill"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := f.s.ExecuteIdentityOperation(t.Context(), IdentityOperationInput{
		Kind: IdentityOperationDelete, PersonID: f.person.ID, IdempotencyKey: key, Actor: "drill",
		Request: request, Evidence: request,
	}, func(ctx context.Context, tx pgx.Tx, op *IdentityOperation) (json.RawMessage, error) {
		outcome, err := cleanup(ctx, tx, op, version, limit)
		if err != nil {
			return nil, err
		}
		return json.Marshal(map[string]string{"operation_id": op.ID.String(), "outcome": outcome})
	})
	if err != nil {
		return "", false, err
	}
	var receipt struct {
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(result.Operation.Result, &receipt); err != nil {
		t.Fatal(err)
	}
	return receipt.Outcome, result.Replayed, nil
}

func seedDerivedDrill(t *testing.T, f identityNormalizationFixture, held bool) {
	t.Helper()
	seedCleanupDrill(t, f, held, 31)
}

func seedCleanupDrill(t *testing.T, f identityNormalizationFixture, held bool, days int) {
	t.Helper()
	_, err := f.s.db.Exec(t.Context(), `
		INSERT INTO identity_operations (id, kind, person_id, idempotency_key, request_hash, actor, normalizer_version)
		VALUES (gen_random_uuid(), 'takedown', $1, 'remove', repeat('a',64), 'drill', 1000);
		INSERT INTO privacy_states (person_id, takedown_at, retention_policy, deletion_state, legal_hold_until)
		VALUES ($1, now() - $4 * interval '24 hours', '{"derived_days":30,"raw_days":90,"audit_days":365,"backup_days":35}',
		        'takedown_pending', CASE WHEN $3 THEN now() + interval '1 day' END);
		UPDATE normalized_events SET is_current = false;
		INSERT INTO sync_runs (id,person_id,forge_instance_id,source_key,status)
		    VALUES (gen_random_uuid(),$1,$2,'github_history','canceled');
		INSERT INTO jobs (id,person_id,forge_instance_id,source_key,status,sync_run_id)
		    SELECT gen_random_uuid(),$1,$2,'github_history','canceled',id FROM sync_runs;
		INSERT INTO job_idempotency_keys (person_id,forge_instance_id,source_key,idempotency_key,job_id)
		    SELECT $1,$2,'github_history','old',id FROM jobs;
		INSERT INTO collection_scan_gaps (job_id,range_start,range_end,gap_reason)
		    SELECT id,now()-interval '1 hour',now(),'gap' FROM jobs;
		INSERT INTO sync_coverage (id,person_id,forge_instance_id,source_key,range_start,range_end,status,sync_run_id)
		    SELECT gen_random_uuid(),$1,$2,'github_history',now()-interval '1 hour',now(),'complete',id FROM sync_runs;
		INSERT INTO known_repositories (person_id,forge_instance_id,repository) VALUES ($1,$2,'org/repo');
		INSERT INTO checkpoints (person_id,forge_instance_id,source_key) VALUES ($1,$2,'github_history');
		INSERT INTO contribution_counts (id,person_id,forge_instance_id,activity_date,metric,value)
		    VALUES (gen_random_uuid(),$1,$2,current_date,'issues',1)`,
		pgx.QueryExecModeSimpleProtocol, f.person.ID, f.forge.ID, held, days)
	if err != nil {
		t.Fatal(err)
	}
}

func TestDerivedCleanupDrill(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	seedDerivedDrill(t, f, true)
	check := func(key string, version int64, limit int, want string, replay bool) {
		t.Helper()
		got, repeated, err := runDerivedDrill(t, f, key, version, limit)
		if err != nil || got != want || repeated != replay {
			t.Fatalf("%s = %s, replay=%t, err=%v; want %s, %t", key, got, repeated, err, want, replay)
		}
	}
	check("held", 1, 100, "held", false)
	release := true
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "release"},
		RetentionChange{ExpectedVersion: 1, Reason: "case", ReleaseHold: &release}); err != nil {
		t.Fatal(err)
	}
	check("held", 1, 100, "held", true)
	if _, _, err := runDerivedDrill(t, f, "stale", 1, 100); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("stale version: %v", err)
	}
	check("first", 2, 1, "more", false)
	check("first", 2, 1, "more", true)
	policy := defaultPrivacyRetentionPolicy()
	if _, _, err := f.s.ChangePrivacyRetention(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "late-policy"},
		RetentionChange{ExpectedVersion: 2, Reason: "case", Policy: &policy}); !errors.Is(err, ErrIdentityConflict) {
		t.Fatalf("policy replacement after cleanup began: %v", err)
	}
	var intact bool
	if err := f.s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs)
		AND NOT EXISTS (SELECT 1 FROM normalized_events)
		AND (SELECT count(*) FROM privacy_derived_batches) = 1`).Scan(&intact); err != nil || !intact {
		t.Fatalf("first batch did not respect its limit: %v", err)
	}
	check("second", 2, 100, "derived_complete", false)
	check("again", 2, 100, "derived_complete", false)
	if _, err := f.s.db.Exec(ctx, `INSERT INTO normalization_jobs (raw_event_id,normalizer_version) VALUES ($1,2)`, f.rawEventID); err != nil {
		t.Fatal(err)
	}
	claim, found, err := f.s.ClaimNormalizationJob(ctx, "drill", 2, time.Minute)
	if err != nil || !found {
		t.Fatalf("normalization claim: %t, %v", found, err)
	}
	if err := f.s.CompleteNormalization(ctx, claim, []event.Action{{
		Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.ReplaceNormalizedActions(ctx, f.rawEventID, 3, []NormalizedActionInput{{
		ActionKey: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt,
	}}); err != nil {
		t.Fatal(err)
	}
	var clean bool
	if err := f.s.db.QueryRow(ctx, `
		SELECT NOT EXISTS (SELECT 1 FROM normalized_events) AND NOT EXISTS (SELECT 1 FROM event_people)
		   AND NOT EXISTS (SELECT 1 FROM contribution_counts) AND NOT EXISTS (SELECT 1 FROM checkpoints)
		   AND NOT EXISTS (SELECT 1 FROM known_repositories) AND NOT EXISTS (SELECT 1 FROM sync_coverage)
		   AND NOT EXISTS (SELECT 1 FROM sync_runs) AND NOT EXISTS (SELECT 1 FROM jobs)
		   AND NOT EXISTS (SELECT 1 FROM collection_scan_gaps) AND NOT EXISTS (SELECT 1 FROM job_idempotency_keys)
		   AND EXISTS (SELECT 1 FROM raw_events WHERE id = $1 AND payload = '{}')
		   AND EXISTS (SELECT 1 FROM raw_event_actor_keys WHERE raw_event_id = $1)
		   AND EXISTS (SELECT 1 FROM identity_assignments WHERE person_id = $2)
		   AND (SELECT count(*) FROM privacy_revisions WHERE kind = 'delete') = 2`,
		f.rawEventID, f.person.ID).Scan(&clean); err != nil || !clean {
		t.Fatalf("cleanup or replay failed: %v", err)
	}
	if os.Getenv("UATU_DRILL_SOCKET") != "" {
		var schema string
		if err := f.s.db.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, "bash", "../../test/e2e/derived_restore.sh", schema)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("derived restore drill: %v\n%s", err, output)
		}
		t.Logf("%s", output)
	}
}

func TestDerivedCleanupShared(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	other := newAssignedPerson(t, f.s, f.forge, "Other", "other")
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO event_people (normalized_event_id,person_id,role,occurred_at,identity_claim_id)
		SELECT id,$1,'reviewer',occurred_at,$2 FROM normalized_events`, other.person.ID, other.claimID); err != nil {
		t.Fatal(err)
	}
	seedDerivedDrill(t, f, false)
	hold := time.Now().Add(time.Hour)
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		Operation: IdentityOperationInput{IdempotencyKey: "other"}, PersonID: other.person.ID, LegalHoldUntil: &hold, Reason: "case",
	}); err != nil {
		t.Fatal(err)
	}
	if got, _, err := runDerivedDrill(t, f, "shared", 1, 100); err != nil || got != "derived_complete" {
		t.Fatalf("shared: %s, %v", got, err)
	}
	var remaining uuid.UUID
	if err := f.s.db.QueryRow(ctx, `SELECT person_id FROM event_people
		WHERE (SELECT count(*) FROM event_people) = 1 AND EXISTS (SELECT 1 FROM raw_events)
		AND NOT EXISTS (SELECT 1 FROM privacy_derived_events WHERE exclusive_owner)`).Scan(&remaining); err != nil || remaining != other.person.ID {
		t.Fatalf("held contributor: %s, %v", remaining, err)
	}
}

func TestDerivedCleanupRollback(t *testing.T) {
	f := newIdentityNormalizationFixture(t)
	ctx := t.Context()
	seedDerivedDrill(t, f, false)
	if _, err := f.s.db.Exec(ctx, `ALTER TABLE privacy_derived_events ADD CONSTRAINT drill_failure CHECK (false)`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runDerivedDrill(t, f, "fail", 1, 100); err == nil {
		t.Fatal("expected disposition failure")
	}
	var intact bool
	if err := f.s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs) AND EXISTS (SELECT 1 FROM event_people)
		AND NOT EXISTS (SELECT 1 FROM identity_operations WHERE kind='delete')
		AND (SELECT revision FROM privacy_installation) = 1`).Scan(&intact); err != nil || !intact {
		t.Fatalf("partial cleanup escaped rollback: %v", err)
	}
	if _, err := f.s.db.Exec(ctx, `DELETE FROM raw_event_actor_keys`); err != nil {
		t.Fatal(err)
	}
	if got, _, err := runDerivedDrill(t, f, "fail", 1, 100); err != nil || got != "review_required" {
		t.Fatalf("ambiguous ownership: %s, %v", got, err)
	}
}
