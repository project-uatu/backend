// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestOpen_requiresPostgreSQLURL(t *testing.T) {
	_, err := Open(t.Context(), Options{
		MinConns: 0, MaxConns: 1, ConnectTimeout: time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "UATU_DATABASE_URL is required") {
		t.Fatalf("Open without URL error = %v, want required URL error", err)
	}
}

func TestOpen_serializesConcurrentMigrations(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()

	const clients = 4
	errs := make([]error, clients)
	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			errs[i] = Migrate(t.Context(), options)
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("Migrate client %d: %v", i, err)
		}
	}
	store, err := Open(t.Context(), options)
	if err != nil {
		t.Fatalf("Open migrated database: %v", err)
	}
	defer store.Close()
	stores := []*Store{store}

	var count int
	if err := stores[0].db.QueryRow(t.Context(),
		"SELECT count(*) FROM schema_migrations WHERE version = 1").Scan(&count); err != nil {
		t.Fatalf("count initial migrations: %v", err)
	}
	if count != 1 {
		t.Errorf("initial migration rows = %d, want 1", count)
	}
}

func TestOpen_migrationConsolidatesActiveCollectionJobs(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	options.UpgradeAuthorization = &UpgradeAuthorization{Purpose: "live", TicketID: uuid.New()}
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		t.Fatalf("connect to migration test schema: %v", err)
	}
	defer func() {
		if err := conn.Close(context.Background()); err != nil {
			t.Errorf("close migration test connection: %v", err)
		}
	}()
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatalf("load migrations: %v", err)
	}
	if len(migrations) < 3 {
		t.Fatalf("migration count = %d, want at least 3", len(migrations))
	}
	if _, err := conn.Exec(t.Context(), `
		CREATE TABLE schema_migrations (
			version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatalf("create schema migration history: %v", err)
	}
	for _, migration := range migrations[:2] {
		if _, err := conn.Exec(t.Context(), migration.sql, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("apply migration %s: %v", migration.name, err)
		}
		if _, err := conn.Exec(t.Context(), `
			INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`,
			migration.version, migration.name, migration.checksum); err != nil {
			t.Fatalf("record migration %s: %v", migration.name, err)
		}
	}
	personID, forgeID, runID := uuid.New(), uuid.New(), uuid.New()
	runningJobID, queuedJobID := uuid.New(), uuid.New()
	if _, err := conn.Exec(t.Context(), "INSERT INTO persons (id) VALUES ($1)", personID); err != nil {
		t.Fatalf("create migration test person: %v", err)
	}
	if _, err := conn.Exec(t.Context(), `
		INSERT INTO forge_instances (id, provider, base_url) VALUES ($1, 'forgejo', 'https://forge.example')`,
		forgeID); err != nil {
		t.Fatalf("create migration test forge: %v", err)
	}
	if _, err := conn.Exec(t.Context(), `
		INSERT INTO sync_runs (id, person_id, forge_instance_id, source_key, status)
		VALUES ($1, $2, $3, 'forge', 'running')`, runID, personID, forgeID); err != nil {
		t.Fatalf("create running sync run: %v", err)
	}
	if _, err := conn.Exec(t.Context(), `
		INSERT INTO jobs
			(id, person_id, forge_instance_id, source_key, status, lease_owner,
			 lease_expires_at, fencing_token, sync_run_id, idempotency_key)
		VALUES ($1, $2, $3, 'forge', 'running', 'worker', now() + interval '1 minute', $4, $5, 'running-key'),
		       ($6, $2, $3, 'forge', 'queued', '', NULL, NULL, NULL, 'queued-key')`,
		runningJobID, personID, forgeID, uuid.New(), runID, queuedJobID); err != nil {
		t.Fatalf("create duplicate active jobs: %v", err)
	}

	s := openTestStore(t, options)
	var queuedStatus, runStatus string
	if err := s.db.QueryRow(t.Context(), "SELECT status FROM jobs WHERE id = $1", queuedJobID).Scan(&queuedStatus); err != nil {
		t.Fatalf("load superseded queued job: %v", err)
	}
	if err := s.db.QueryRow(t.Context(), "SELECT status FROM sync_runs WHERE id = $1", runID).Scan(&runStatus); err != nil {
		t.Fatalf("load winning sync run: %v", err)
	}
	if queuedStatus != "canceled" || runStatus != "running" {
		t.Errorf("migration statuses = job %q, run %q; want canceled queued job and live running job", queuedStatus, runStatus)
	}
	var queuedKeyJob uuid.UUID
	if err := s.db.QueryRow(t.Context(), `
		SELECT job_id FROM job_idempotency_keys
		WHERE person_id = $1 AND forge_instance_id = $2 AND source_key = 'forge'
		  AND idempotency_key = 'queued-key'`, personID, forgeID).Scan(&queuedKeyJob); err != nil {
		t.Fatalf("load consolidated idempotency association: %v", err)
	}
	if queuedKeyJob != runningJobID {
		t.Errorf("queued idempotency key points to %s, want winning job %s", queuedKeyJob, runningJobID)
	}
}

func TestOpen_migrationHandlesNullRawEventActorKeys(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	options.UpgradeAuthorization = &UpgradeAuthorization{Purpose: "live", TicketID: uuid.New()}
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		t.Fatalf("connect to migration test schema: %v", err)
	}
	defer func() {
		if err := conn.Close(context.Background()); err != nil {
			t.Errorf("close migration test connection: %v", err)
		}
	}()
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatalf("load migrations: %v", err)
	}
	if len(migrations) < 6 {
		t.Fatalf("migration count = %d, want migration 006", len(migrations))
	}
	if _, err := conn.Exec(t.Context(), `
		CREATE TABLE schema_migrations (
			version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatalf("create schema migration history: %v", err)
	}
	for _, migration := range migrations[:5] {
		if _, err := conn.Exec(t.Context(), migration.sql, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("apply migration %s: %v", migration.name, err)
		}
		if _, err := conn.Exec(t.Context(), `
			INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`,
			migration.version, migration.name, migration.checksum); err != nil {
			t.Fatalf("record migration %s: %v", migration.name, err)
		}
	}
	forgeID, rawEventID := uuid.New(), uuid.New()
	if _, err := conn.Exec(t.Context(), `
		INSERT INTO forge_instances (id, provider, base_url)
		VALUES ($1, 'github', 'https://github.example')`, forgeID); err != nil {
		t.Fatalf("create migration fixture forge: %v", err)
	}
	if _, err := conn.Exec(t.Context(), `
		INSERT INTO raw_events
			(id, forge_instance_id, external_id, kind, payload, payload_schema_version, actor_keys)
		VALUES ($1, $2, 'null-actors', 'activity', '{}', 1, 'null'::jsonb)`,
		rawEventID, forgeID); err != nil {
		t.Fatalf("create raw event with JSON null actors: %v", err)
	}

	s := openTestStore(t, options)
	var indexed int
	if err := s.db.QueryRow(t.Context(),
		"SELECT count(*) FROM raw_event_actor_keys WHERE raw_event_id = $1", rawEventID).Scan(&indexed); err != nil {
		t.Fatalf("count indexed actors after migration: %v", err)
	}
	if indexed != 0 {
		t.Errorf("indexed actors from JSON null = %d, want 0", indexed)
	}
}

func TestOpen_rejectsMigrationChecksumChange(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	store := openTestStore(t, options)

	if _, err := store.db.Exec(t.Context(),
		"UPDATE schema_migrations SET checksum = 'invalid' WHERE version = 1"); err != nil {
		t.Fatalf("change migration checksum: %v", err)
	}
	if err := Migrate(t.Context(), options); err == nil || !strings.Contains(err.Error(), "checksum does not match") {
		t.Fatalf("Migrate modified migration error = %v, want checksum mismatch", err)
	}
	if _, err := Open(t.Context(), options); !errors.Is(err, ErrSchemaIncompatible) {
		t.Fatalf("Open modified migration error = %v, want ErrSchemaIncompatible", err)
	}
}

func TestMigrate_rejectsNewerSchema(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	store := openTestStore(t, options)
	if _, err := store.db.Exec(t.Context(), `
		INSERT INTO schema_migrations (version, name, checksum)
		VALUES (99, 'future.sql', 'future')`); err != nil {
		t.Fatalf("insert newer schema version: %v", err)
	}
	if err := Migrate(t.Context(), options); err == nil || !strings.Contains(err.Error(), "newer than supported") {
		t.Fatalf("Migrate newer schema error = %v, want newer-version error", err)
	}
	// Old replicas keep running while a newer release has already migrated.
	old, err := Open(t.Context(), options)
	if err != nil {
		t.Fatalf("Open newer schema: %v", err)
	}
	defer old.Close()
	if err := old.Ready(t.Context()); err != nil {
		t.Errorf("Ready newer schema = %v, want nil", err)
	}
}

func TestOpen_requiresMigratedSchema(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	if _, err := Open(t.Context(), options); !errors.Is(err, ErrSchemaIncompatible) {
		t.Fatalf("Open unmigrated database error = %v, want ErrSchemaIncompatible", err)
	}
}

func TestStore_readyReportsOutdatedSchema(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	store := openTestStore(t, options)
	if err := store.Ready(t.Context()); err != nil {
		t.Fatalf("Ready migrated database = %v, want nil", err)
	}
	if _, err := store.db.Exec(t.Context(), "DELETE FROM schema_migrations WHERE version = 1"); err != nil {
		t.Fatalf("remove migration record: %v", err)
	}
	if err := store.Ready(t.Context()); !errors.Is(err, ErrSchemaIncompatible) {
		t.Errorf("Ready outdated schema = %v, want ErrSchemaIncompatible", err)
	}
}

func TestStore_personTimelineAndIdentityConflicts(t *testing.T) {
	store := testStore(t)
	ctx := t.Context()
	nameOne, nameTwo := "one", "two"
	personOne, err := store.CreatePerson(ctx, &nameOne)
	if err != nil {
		t.Fatalf("CreatePerson one: %v", err)
	}

	personTwo, err := store.CreatePerson(ctx, &nameTwo)
	if err != nil {
		t.Fatalf("CreatePerson two: %v", err)
	}
	instance, err := store.CreateForgeInstance(ctx, "github", "https://github.com")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	key := IdentityKey{
		ForgeInstanceID: &instance.ID,
		Kind:            "login",
		Value:           "OctoCat",
		Normalized:      "octocat",
	}
	claimOne, err := store.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: key,
		PersonID:    personOne.ID,
		Method:      "manual",
		ReviewedBy:  "maintainer",
		Disposition: "accepted",
	})
	if err != nil {
		t.Fatalf("ClaimIdentity one: %v", err)
	}
	claimTwo, err := store.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: key,
		PersonID:    personTwo.ID,
		Method:      "automatic",
		Disposition: "accepted",
	})
	if err != nil {
		t.Fatalf("ClaimIdentity conflict: %v", err)
	}
	if claimTwo.Disposition != "conflict" {
		t.Errorf("conflicting claim disposition = %q, want conflict", claimTwo.Disposition)
	}

	eventID, err := store.SaveRawEvent(ctx, RawEventInput{
		ForgeInstanceID:      instance.ID,
		ExternalID:           "pull:1",
		Kind:                 "pull_request",
		Payload:              json.RawMessage(`{"number":1}`),
		PayloadSchemaVersion: 1,
	})
	if err != nil {
		t.Fatalf("SaveRawEvent: %v", err)
	}
	openedAt := time.Date(2020, 1, 3, 12, 0, 0, 0, time.UTC)
	mergedAt := time.Date(2024, 5, 8, 15, 30, 0, 0, time.UTC)
	actions := []NormalizedActionInput{
		{ActionKey: "opened", Kind: "pull_request_opened", OccurredAt: openedAt, Project: "owner/repo"},
		{ActionKey: "merged", Kind: "pull_request_merged", OccurredAt: mergedAt, Project: "owner/repo"},
	}
	if err := store.ReplaceNormalizedActions(ctx, eventID, 1, actions); err != nil {
		t.Fatalf("ReplaceNormalizedActions: %v", err)
	}
	var openedID, mergedID uuid.UUID
	if err := store.db.QueryRow(ctx, `
		SELECT id FROM normalized_events WHERE raw_event_id = $1 AND action_key = 'opened' AND is_current`,
		eventID).Scan(&openedID); err != nil {
		t.Fatalf("load opened action: %v", err)
	}
	if err := store.db.QueryRow(ctx, `
		SELECT id FROM normalized_events WHERE raw_event_id = $1 AND action_key = 'merged' AND is_current`,
		eventID).Scan(&mergedID); err != nil {
		t.Fatalf("load merged action: %v", err)
	}
	for _, actionID := range []uuid.UUID{openedID, mergedID} {
		if err := store.ReplaceEventPeople(ctx, actionID, []EventPersonInput{{
			PersonID: personOne.ID, Role: "author", IdentityClaimID: &claimOne.ID,
		}}); err != nil {
			t.Fatalf("ReplaceEventPeople: %v", err)
		}
	}

	entries, err := store.Timeline(ctx, personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline: %v", err)
	}
	if len(entries) != 2 || !entries[0].OccurredAt.Equal(mergedAt) || !entries[1].OccurredAt.Equal(openedAt) {
		t.Errorf("Timeline entries = %+v, want merged then opened across years", entries)
	}
	tx, err := store.db.Begin(ctx)
	if err != nil {
		t.Fatalf("begin timeline index check: %v", err)
	}
	rollback := func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Errorf("rollback timeline index check: %v", err)
		}
	}
	if _, err := tx.Exec(ctx, "SET LOCAL enable_seqscan = off"); err != nil {
		rollback()
		t.Fatalf("disable sequential scans for index check: %v", err)
	}
	planRows, err := tx.Query(ctx, `
		EXPLAIN SELECT normalized_event_id FROM event_people
		WHERE person_id = $1 AND occurred_at >= $2 AND occurred_at < $3
		ORDER BY occurred_at DESC, normalized_event_id`,
		personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		rollback()
		t.Fatalf("explain timeline index query: %v", err)
	}
	var plan strings.Builder
	for planRows.Next() {
		var line string
		if err := planRows.Scan(&line); err != nil {
			planRows.Close()
			rollback()
			t.Fatalf("scan timeline query plan: %v", err)
		}
		plan.WriteString(line)
	}
	planRows.Close()
	if err := planRows.Err(); err != nil {
		rollback()
		t.Fatalf("read timeline query plan: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback timeline index check: %v", err)
	}
	if !strings.Contains(plan.String(), "event_people_timeline_idx") {
		t.Errorf("timeline query plan = %q, want event_people_timeline_idx", plan.String())
	}
	buckets, err := store.TimelineCounts(ctx, personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), TimeBucketMonth)
	if err != nil {
		t.Fatalf("TimelineCounts: %v", err)
	}
	if len(buckets) != 2 || buckets[0].Count != 1 || buckets[1].Count != 1 {
		t.Errorf("monthly timeline buckets = %+v, want two buckets with one action each", buckets)
	}

	actions[0].OccurredAt = time.Date(2023, 1, 3, 12, 0, 0, 0, time.UTC)
	if err := store.ReplaceNormalizedActions(ctx, eventID, 1, actions); err != nil {
		t.Fatalf("re-collect normalized actions: %v", err)
	}
	entries, err = store.Timeline(ctx, personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline after re-collection: %v", err)
	}
	if len(entries) != 2 || !entries[1].OccurredAt.Equal(openedAt) {
		t.Errorf("timeline after re-collection = %+v, want original action time", entries)
	}

	// actions[0] still carries the changed 2023 time; a new normalizer version
	// must keep the action's established occurrence time.
	if err := store.ReplaceNormalizedActions(ctx, eventID, 2, actions); err != nil {
		t.Fatalf("re-normalize actions: %v", err)
	}
	entries, err = store.Timeline(ctx, personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline after re-normalization: %v", err)
	}
	if len(entries) != 2 || !entries[1].OccurredAt.Equal(openedAt) {
		t.Errorf("timeline after re-normalization = %+v, want both actions with original dates", entries)
	}
	if err := store.ReplaceNormalizedActions(ctx, eventID, 3, actions); err != nil {
		t.Fatalf("re-normalize actions with a third version: %v", err)
	}
	entries, err = store.Timeline(ctx, personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline after third normalizer version: %v", err)
	}
	if len(entries) != 2 {
		t.Errorf("timeline after third normalizer version = %+v, want both actions without duplicate links", entries)
	}
	var currentActionCount int
	if err := store.db.QueryRow(ctx, `
		SELECT count(*) FROM normalized_events
		WHERE raw_event_id = $1 AND is_current`, eventID).Scan(&currentActionCount); err != nil {
		t.Fatalf("count current normalized actions: %v", err)
	}
	if currentActionCount != 2 {
		t.Errorf("current normalized action count = %d, want 2 across versions", currentActionCount)
	}

	observedAt := time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC)
	for _, value := range []int64{2, 3} {
		if err := store.AddContributionCount(ctx, ContributionCountInput{
			PersonID: personOne.ID, ForgeInstanceID: instance.ID,
			ActivityDate: openedAt, Metric: "contributions", Kind: "commit",
			Value: value, ObservedAt: observedAt.Add(time.Duration(value) * time.Hour),
		}); err != nil {
			t.Fatalf("AddContributionCount: %v", err)
		}
	}
	counts, err := store.ContributionCounts(ctx, personOne.ID, time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2020, 2, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("ContributionCounts: %v", err)
	}
	if len(counts) != 2 || counts[0].Value != 2 || counts[1].Value != 3 {
		t.Errorf("contribution count observations = %+v, want both observations", counts)
	}

	run, err := store.StartSyncRun(ctx, personOne.ID, instance.ID, "github-history")
	if err != nil {
		t.Fatalf("StartSyncRun: %v", err)
	}
	if err := store.RecordCoverage(ctx, personOne.ID, instance.ID, "github-history",
		time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		"complete", "", &run.ID); err != nil {
		t.Fatalf("RecordCoverage: %v", err)
	}
	if err := store.FinishSyncRun(ctx, run.ID, "succeeded", json.RawMessage(`{"pages":4}`)); err != nil {
		t.Fatalf("FinishSyncRun: %v", err)
	}
	coverage, err := store.Coverage(ctx, personOne.ID, instance.ID, "github-history",
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("Coverage: %v", err)
	}
	if len(coverage) != 1 || coverage[0].Status != "complete" {
		t.Errorf("Coverage = %+v, want one complete interval", coverage)
	}
	if err := store.RecordCoverage(ctx, personOne.ID, instance.ID, "github-history",
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC),
		"gap", "upstream history limit", nil); err != nil {
		t.Fatalf("RecordCoverage gap: %v", err)
	}
	coverage, err = store.Coverage(ctx, personOne.ID, instance.ID, "github-history",
		time.Date(2024, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("Coverage with gap: %v", err)
	}
	if len(coverage) != 2 || coverage[0].Status != "complete" || coverage[1].Status != "gap" {
		t.Errorf("Coverage with gap = %+v, want complete interval then gap", coverage)
	}

	manualReassignment, err := store.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: key,
		PersonID:    personTwo.ID,
		Method:      "manual",
		ReviewedBy:  "maintainer",
		Disposition: "accepted",
	})
	if err != nil {
		t.Fatalf("manual identity reassignment: %v", err)
	}
	if manualReassignment.Disposition != "accepted" {
		t.Errorf("manual reassignment disposition = %q, want accepted", manualReassignment.Disposition)
	}
	entries, err = store.Timeline(ctx, personOne.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline after reassignment: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("old person's timeline after reassignment = %+v, want no stale links", entries)
	}
	entries, err = store.Timeline(ctx, personTwo.ID, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline after reassignment for new person: %v", err)
	}
	if len(entries) != 2 {
		t.Errorf("new person's timeline after reassignment = %+v, want both actions", entries)
	}
	if err := store.DeletePerson(ctx, personTwo.ID); err != nil {
		t.Fatalf("DeletePerson: %v", err)
	}
	var assignmentCount int
	if err := store.db.QueryRow(ctx,
		"SELECT count(*) FROM identity_assignments WHERE person_id = $1", personTwo.ID).
		Scan(&assignmentCount); err != nil {
		t.Fatalf("count assignments after deletion: %v", err)
	}
	if assignmentCount != 0 {
		t.Errorf("person assignments after deletion = %d, want 0", assignmentCount)
	}
	if err := store.DeletePerson(ctx, personOne.ID); err != nil {
		t.Fatalf("DeletePerson for final identity owner: %v", err)
	}
	var identityKeyCount int
	if err := store.db.QueryRow(ctx,
		"SELECT count(*) FROM identity_keys WHERE id = $1", claimOne.IdentityKeyID).Scan(&identityKeyCount); err != nil {
		t.Fatalf("count identity keys after final owner deletion: %v", err)
	}
	if identityKeyCount != 0 {
		t.Errorf("identity keys after deleting their final owner = %d, want 0", identityKeyCount)
	}
	var rawEventCount int
	if err := store.db.QueryRow(ctx,
		"SELECT count(*) FROM raw_events WHERE id = $1", eventID).Scan(&rawEventCount); err != nil {
		t.Fatalf("count raw events after person deletion: %v", err)
	}
	if rawEventCount != 1 {
		t.Errorf("raw events after person deletion = %d, want shared source event retained", rawEventCount)
	}
}

func TestStore_concurrentIdentityReassignmentAndNormalization(t *testing.T) {
	fixture := newIdentityEventFixture(t, true)
	start := make(chan struct{})
	claimDone := make(chan error, 1)
	normalizeDone := make(chan error, 1)
	go func() {
		<-start
		_, err := fixture.store.ClaimIdentity(t.Context(), IdentityClaimInput{
			IdentityKey: fixture.key,
			PersonID:    fixture.newPerson.ID,
			Method:      "manual",
			ReviewedBy:  "maintainer",
			Disposition: "accepted",
		})
		claimDone <- err
	}()
	go func() {
		<-start
		normalizeDone <- fixture.store.ReplaceNormalizedActions(t.Context(), fixture.rawEventID, 2, []NormalizedActionInput{
			fixture.action,
		})
	}()
	close(start)
	if err := <-claimDone; err != nil {
		t.Fatalf("ClaimIdentity during normalization: %v", err)
	}
	if err := <-normalizeDone; err != nil {
		t.Fatalf("ReplaceNormalizedActions during reassignment: %v", err)
	}

	var linkedCount int
	if err := fixture.store.db.QueryRow(t.Context(), `
		SELECT count(*)
		FROM event_people ep
		JOIN normalized_events ne ON ne.id = ep.normalized_event_id
		JOIN identity_assignments ia
		  ON ia.claim_id = ep.identity_claim_id AND ia.person_id = ep.person_id
		WHERE ne.raw_event_id = $1 AND ne.is_current AND ep.person_id = $2`,
		fixture.rawEventID, fixture.newPerson.ID).Scan(&linkedCount); err != nil {
		t.Fatalf("count links for reassigned person after normalization: %v", err)
	}
	if linkedCount != 1 {
		t.Errorf("current links for reassigned person = %d, want 1", linkedCount)
	}
}

func TestStore_concurrentIdentityReassignmentAndEventPeopleReplacement(t *testing.T) {
	fixture := newIdentityEventFixture(t, false)
	start := make(chan struct{})
	claimDone := make(chan error, 1)
	replaceDone := make(chan error, 1)
	go func() {
		<-start
		_, err := fixture.store.ClaimIdentity(t.Context(), IdentityClaimInput{
			IdentityKey: fixture.key,
			PersonID:    fixture.newPerson.ID,
			Method:      "manual",
			ReviewedBy:  "maintainer",
			Disposition: "accepted",
		})
		claimDone <- err
	}()
	go func() {
		<-start
		replaceDone <- fixture.store.ReplaceEventPeople(t.Context(), fixture.actionID, []EventPersonInput{{
			PersonID: fixture.oldPerson.ID, Role: "author", IdentityClaimID: &fixture.claim.ID,
		}})
	}()
	close(start)
	if err := <-claimDone; err != nil {
		t.Fatalf("ClaimIdentity during event-person replacement: %v", err)
	}
	replaceErr := <-replaceDone
	if replaceErr != nil && !strings.Contains(replaceErr.Error(), "current identity assignment") {
		t.Fatalf("ReplaceEventPeople during reassignment: %v", replaceErr)
	}

	var staleLinks, validLinks int
	if err := fixture.store.db.QueryRow(t.Context(), `
		SELECT count(*) FILTER (WHERE ep.person_id = $2),
		       count(*) FILTER (WHERE ep.person_id = $3 AND ia.claim_id IS NOT NULL)
		FROM event_people ep
		JOIN normalized_events ne ON ne.id = ep.normalized_event_id
		LEFT JOIN identity_assignments ia
		  ON ia.claim_id = ep.identity_claim_id AND ia.person_id = ep.person_id
		WHERE ne.id = $1 AND ne.is_current`,
		fixture.actionID, fixture.oldPerson.ID, fixture.newPerson.ID).Scan(&staleLinks, &validLinks); err != nil {
		t.Fatalf("count current event-person links after reassignment: %v", err)
	}
	if staleLinks != 0 {
		t.Errorf("current links for old person = %d, want 0", staleLinks)
	}
	if validLinks > 1 {
		t.Errorf("valid current links for reassigned person = %d, want at most 1", validLinks)
	}
}

func TestStore_concurrentFirstEventLinkAndNormalization(t *testing.T) {
	fixture := newIdentityEventFixture(t, false)
	ctx := t.Context()
	for i := range 20 {
		rawEventID, err := fixture.store.SaveRawEvent(ctx, RawEventInput{
			ForgeInstanceID:      *fixture.key.ForgeInstanceID,
			ExternalID:           fmt.Sprintf("pull:first-link:%d", i),
			Kind:                 "pull_request",
			Payload:              json.RawMessage(`{}`),
			PayloadSchemaVersion: 1,
		})
		if err != nil {
			t.Fatalf("SaveRawEvent %d: %v", i, err)
		}
		if err := fixture.store.ReplaceNormalizedActions(ctx, rawEventID, 1,
			[]NormalizedActionInput{fixture.action}); err != nil {
			t.Fatalf("ReplaceNormalizedActions %d initial: %v", i, err)
		}
		var actionID uuid.UUID
		if err := fixture.store.db.QueryRow(ctx, `
			SELECT id FROM normalized_events WHERE raw_event_id = $1 AND is_current`,
			rawEventID).Scan(&actionID); err != nil {
			t.Fatalf("load action %d: %v", i, err)
		}

		start := make(chan struct{})
		replaceDone := make(chan error, 1)
		normalizeDone := make(chan error, 1)
		go func() {
			<-start
			replaceDone <- fixture.store.ReplaceEventPeople(ctx, actionID, []EventPersonInput{{
				PersonID: fixture.oldPerson.ID, Role: "author", IdentityClaimID: &fixture.claim.ID,
			}})
		}()
		go func() {
			<-start
			normalizeDone <- fixture.store.ReplaceNormalizedActions(ctx, rawEventID, 2,
				[]NormalizedActionInput{fixture.action})
		}()
		close(start)
		replaceErr := <-replaceDone
		if err := <-normalizeDone; err != nil {
			t.Fatalf("ReplaceNormalizedActions %d during linking: %v", i, err)
		}
		if replaceErr != nil && !errors.Is(replaceErr, ErrNotFound) {
			t.Fatalf("ReplaceEventPeople %d during normalization: %v", i, replaceErr)
		}

		var currentLinks int
		if err := fixture.store.db.QueryRow(ctx, `
			SELECT count(*)
			FROM event_people ep
			JOIN normalized_events ne ON ne.id = ep.normalized_event_id
			WHERE ne.raw_event_id = $1 AND ne.is_current AND ep.person_id = $2`,
			rawEventID, fixture.oldPerson.ID).Scan(&currentLinks); err != nil {
			t.Fatalf("count current links %d: %v", i, err)
		}
		if replaceErr == nil && currentLinks != 1 {
			t.Errorf("iteration %d: current links after successful ReplaceEventPeople = %d, want 1", i, currentLinks)
		}
		if replaceErr != nil && currentLinks != 0 {
			t.Errorf("iteration %d: current links after rejected ReplaceEventPeople = %d, want 0", i, currentLinks)
		}
	}
}

func TestStore_repeatedAcceptedClaimKeepsTimeline(t *testing.T) {
	fixture := newIdentityEventFixture(t, true)
	ctx := t.Context()
	repeated, err := fixture.store.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: fixture.key,
		PersonID:    fixture.oldPerson.ID,
		Method:      "manual",
		ReviewedBy:  "maintainer",
		Disposition: "accepted",
	})
	if err != nil {
		t.Fatalf("ClaimIdentity repeated: %v", err)
	}
	if repeated.ID == fixture.claim.ID || repeated.Disposition != "accepted" {
		t.Fatalf("ClaimIdentity repeated = %+v, want a new accepted claim", repeated)
	}

	entries, err := fixture.store.Timeline(ctx, fixture.oldPerson.ID,
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), 10)
	if err != nil {
		t.Fatalf("Timeline after repeated claim: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("Timeline after repeated claim = %+v, want 1 action", entries)
	}
	buckets, err := fixture.store.TimelineCounts(ctx, fixture.oldPerson.ID,
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), TimeBucketYear)
	if err != nil {
		t.Fatalf("TimelineCounts after repeated claim: %v", err)
	}
	if len(buckets) != 1 || buckets[0].Count != 1 {
		t.Errorf("TimelineCounts after repeated claim = %+v, want one bucket with 1 action", buckets)
	}
}

type identityEventFixture struct {
	store      *Store
	oldPerson  Person
	newPerson  Person
	key        IdentityKey
	claim      IdentityClaim
	rawEventID uuid.UUID
	actionID   uuid.UUID
	action     NormalizedActionInput
}

func newIdentityEventFixture(t *testing.T, link bool) identityEventFixture {
	t.Helper()
	store := testStore(t)
	ctx := t.Context()
	oldPerson, err := store.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson old: %v", err)
	}
	newPerson, err := store.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatalf("CreatePerson new: %v", err)
	}
	instance, err := store.CreateForgeInstance(ctx, "github", "https://github.com")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	key := IdentityKey{
		ForgeInstanceID: &instance.ID,
		Kind:            "login",
		Value:           "octocat",
		Normalized:      "octocat",
	}
	claim, err := store.ClaimIdentity(ctx, IdentityClaimInput{
		IdentityKey: key,
		PersonID:    oldPerson.ID,
		Method:      "manual",
		ReviewedBy:  "maintainer",
		Disposition: "accepted",
	})
	if err != nil {
		t.Fatalf("ClaimIdentity initial: %v", err)
	}
	rawEventID, err := store.SaveRawEvent(ctx, RawEventInput{
		ForgeInstanceID:      instance.ID,
		ExternalID:           "pull:concurrent",
		Kind:                 "pull_request",
		Payload:              json.RawMessage(`{"number":1}`),
		PayloadSchemaVersion: 1,
	})
	if err != nil {
		t.Fatalf("SaveRawEvent: %v", err)
	}
	action := NormalizedActionInput{
		ActionKey:  "opened",
		Kind:       "pull_request_opened",
		OccurredAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	if err := store.ReplaceNormalizedActions(ctx, rawEventID, 1, []NormalizedActionInput{action}); err != nil {
		t.Fatalf("ReplaceNormalizedActions initial: %v", err)
	}
	var actionID uuid.UUID
	if err := store.db.QueryRow(ctx, `
		SELECT id FROM normalized_events
		WHERE raw_event_id = $1 AND action_key = $2 AND is_current`,
		rawEventID, action.ActionKey).Scan(&actionID); err != nil {
		t.Fatalf("load current normalized action: %v", err)
	}
	if link {
		if err := store.ReplaceEventPeople(ctx, actionID, []EventPersonInput{{
			PersonID: oldPerson.ID, Role: "author", IdentityClaimID: &claim.ID,
		}}); err != nil {
			t.Fatalf("ReplaceEventPeople initial: %v", err)
		}
	}
	return identityEventFixture{
		store: store, oldPerson: oldPerson, newPerson: newPerson, key: key, claim: claim,
		rawEventID: rawEventID, actionID: actionID, action: action,
	}
}

func testStore(t *testing.T) *Store {
	t.Helper()
	options, cleanup := testDatabase(t)
	t.Cleanup(cleanup)
	return openTestStore(t, options)
}

func openTestStore(t *testing.T, options Options) *Store {
	t.Helper()
	if err := Migrate(t.Context(), options); err != nil {
		t.Fatalf("Migrate test database: %v", err)
	}
	store, err := Open(t.Context(), options)
	if err != nil {
		t.Fatalf("Open test store: %v", err)
	}
	t.Cleanup(func() {
		store.Close()
	})
	return store
}

func testDatabase(t *testing.T) (Options, func()) {
	t.Helper()
	databaseURL := os.Getenv("UATU_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("UATU_TEST_DATABASE_URL is not set")
	}
	admin, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connect to isolated PostgreSQL test database: %v", err)
	}
	schema := "uatu_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(t.Context(), "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatalf("create isolated test schema: %v", err)
	}
	parsed, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	query := parsed.Query()
	query.Set("search_path", schema)
	parsed.RawQuery = query.Encode()

	return Options{
			URL:            parsed.String(),
			SSLMode:        "verify-full",
			MinConns:       0,
			MaxConns:       4,
			ConnectTimeout: 5 * time.Second,
		}, func() {
			if _, err := admin.Exec(context.Background(),
				"DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
				t.Errorf("drop isolated test schema: %v", err)
			}
			if err := admin.Close(context.Background()); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
				t.Errorf("close test database connection: %v", err)
			}
		}
}

func TestOpen_rejectsMalformedURLWithoutLeakingCredentials(t *testing.T) {
	secret := "do-not-log"
	_, err := Open(t.Context(), Options{
		URL:            "postgres://user:" + secret + "@[invalid",
		SSLMode:        "verify-full",
		MaxConns:       1,
		ConnectTimeout: time.Second,
	})
	if err == nil {
		t.Fatal("Open malformed URL error = nil, want error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("Open error exposed credential: %v", err)
	}
}

func TestOpen_requiresValidPoolBounds(t *testing.T) {
	tests := []Options{
		{URL: "postgres://localhost/uatu", MaxConns: 0, ConnectTimeout: time.Second},
		{URL: "postgres://localhost/uatu", MinConns: 2, MaxConns: 1, ConnectTimeout: time.Second},
	}
	for i, options := range tests {
		if _, err := Open(t.Context(), options); err == nil {
			t.Errorf("Open options %d error = nil, want pool bounds error", i)
		}
	}
}

func TestWithDefaultSSLMode(t *testing.T) {
	tests := []struct {
		name string
		url  string
		mode string
		want string
		err  bool
	}{
		{name: "secure default", url: "postgres://localhost/uatu", mode: "verify-full", want: "verify-full"},
		{name: "explicit URL mode", url: "postgres://localhost/uatu?sslmode=disable", mode: "verify-full", want: "disable"},
		{name: "invalid scheme", url: "sqlite://uatu.db", mode: "verify-full", err: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := withDefaultSSLMode(tt.url, tt.mode)
			if (err != nil) != tt.err {
				t.Fatalf("withDefaultSSLMode error = %v, wantErr %v", err, tt.err)
			}
			if err == nil {
				parsed, parseErr := url.Parse(got)
				if parseErr != nil {
					t.Fatalf("parse output URL: %v", parseErr)
				}
				if mode := parsed.Query().Get("sslmode"); mode != tt.want {
					t.Errorf("sslmode = %q, want %q", mode, tt.want)
				}
			}
		})
	}
}

func TestMigrations_loadSequentialVersions(t *testing.T) {
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}

	if len(migrations) == 0 {
		t.Fatal("loadMigrations returned no migrations")
	}
	for i, migration := range migrations {
		if migration.version != i+1 || migration.checksum == "" {
			t.Errorf("migration at %d = %+v, want sequential version and checksum", i, migration)
		}
	}
}

func TestStore_tracksGitHubAccountAcrossRename(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	forge, err := s.CreateForgeInstance(ctx, "github", "https://github.com")
	if err != nil {
		t.Fatalf("CreateForgeInstance: %v", err)
	}
	accountCreatedAt := time.Date(2011, 1, 25, 18, 44, 36, 0, time.UTC)
	first, err := s.TrackGitHubAccount(ctx, forge.ID, GitHubAccount{
		AccountID: "42", NodeID: "MDQ6VXNlcjQy", Login: "octocat",
		AccountCreatedAt: accountCreatedAt,
	})
	if err != nil {
		t.Fatalf("TrackGitHubAccount(initial): %v", err)
	}
	renamed, err := s.TrackGitHubAccount(ctx, forge.ID, GitHubAccount{
		AccountID: "42", NodeID: "MDQ6VXNlcjQy", Login: "octo-cat",
		AccountCreatedAt: accountCreatedAt,
	})
	if err != nil {
		t.Fatalf("TrackGitHubAccount(renamed): %v", err)
	}
	if renamed.PersonID != first.PersonID {
		t.Errorf("person after rename = %s, want stable person %s", renamed.PersonID, first.PersonID)
	}
	var assignedLogin string
	if err := s.db.QueryRow(ctx, `
		SELECT ik.normalized_value FROM identity_assignments ia
		JOIN identity_keys ik ON ik.id = ia.identity_key_id
		WHERE ia.person_id = $1 AND ik.forge_instance_id = $2 AND ik.kind = 'login'`,
		first.PersonID, forge.ID).Scan(&assignedLogin); err != nil {
		t.Fatalf("load current GitHub login assignment: %v", err)
	}
	if assignedLogin != "octo-cat" {
		t.Errorf("assigned GitHub login = %q, want updated login", assignedLogin)
	}
	var accountID, login string
	if err := s.db.QueryRow(ctx, `
		SELECT account_id, login FROM github_accounts
		WHERE forge_instance_id = $1 AND person_id = $2`,
		forge.ID, first.PersonID).Scan(&accountID, &login); err != nil {
		t.Fatalf("load GitHub account identity: %v", err)
	}
	if accountID != "42" || login != "octo-cat" {
		t.Errorf("stored GitHub identifiers = %q/%q, want 42/octo-cat", accountID, login)
	}
}
