// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestOpen_migrationRemovesRepositoryNamesFromGapReasons(t *testing.T) {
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
	if len(migrations) < 11 {
		t.Fatalf("migration count = %d, want migration 011", len(migrations))
	}
	if _, err := conn.Exec(t.Context(), `
		CREATE TABLE schema_migrations (
			version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatalf("create schema migration history: %v", err)
	}
	for _, migration := range migrations[:9] {
		if _, err := conn.Exec(t.Context(), migration.sql, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("apply migration %s: %v", migration.name, err)
		}
		if _, err := conn.Exec(t.Context(), `
			INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`,
			migration.version, migration.name, migration.checksum); err != nil {
			t.Fatalf("record migration %s: %v", migration.name, err)
		}
	}

	const (
		unrelated = "GitHub search was capped or incomplete for one UTC day"
		limit     = "commit repository limit reached; scanning the first 50 repositories in stable path order"
	)
	personID, forgeID, jobID, runID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	fixtures := []struct {
		name string
		sql  string
		args []any
	}{
		{"person", `INSERT INTO persons (id) VALUES ($1)`, []any{personID}},
		{"forge", `INSERT INTO forge_instances (id, provider, base_url) VALUES ($1, 'github', 'https://github.example')`, []any{forgeID}},
		{"sync run", `
			INSERT INTO sync_runs (id, person_id, forge_instance_id, source_key, status, fetch_report)
			VALUES ($1, $2, $3, 'github_commits', 'partial', $4::jsonb)`,
			[]any{runID, personID, forgeID, `{"pages":[],"gaps":[
				{"from":"2024-01-01T00:00:00Z","to":"2024-02-01T00:00:00Z","reason":"repository is unavailable: org/secret","boundary":true},
				{"from":"2024-01-01T00:00:00Z","to":"2024-02-01T00:00:00Z","reason":"commit page limit reached for org/secret","boundary":true},
				{"from":"2024-01-01T00:00:00Z","to":"2024-02-01T00:00:00Z","reason":"` + unrelated + `"}]}`}},
		{"job", `
			INSERT INTO jobs (id, person_id, forge_instance_id, source_key, status)
			VALUES ($1, $2, $3, 'github_commits', 'failed')`, []any{jobID, personID, forgeID}},
		{"coverage", `
			INSERT INTO sync_coverage (id, person_id, forge_instance_id, source_key, range_start, range_end, status, gap_reason)
			VALUES
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-01-01', '2024-02-01', 'gap', 'repository is unavailable: org/secret'),
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-01-01', '2024-02-01', 'gap',
				 'repository is private, a fork, or otherwise unavailable for commit scanning: corp/hidden'),
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-01-01', '2024-02-01', 'gap', 'commit page limit reached for org/secret'),
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-01-01', '2024-02-01', 'gap',
				 'no verified author filter is available for org/secret'),
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-01-01', '2024-02-01', 'gap', $3),
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-01-01', '2024-02-01', 'gap', $4),
				(gen_random_uuid(), $1, $2, 'github_commits', '2024-02-01', '2024-03-01', 'complete', '')`,
			[]any{personID, forgeID, unrelated, limit}},
		{"scan gaps", `
			INSERT INTO collection_scan_gaps (job_id, range_start, range_end, gap_reason, boundary)
			VALUES
				($1, '2024-01-01', '2024-02-01', 'repository is unavailable: org/secret', true),
				($1, '2024-01-01', '2024-02-01', 'repository is unavailable: org/other', true),
				($1, '2024-01-01', '2024-02-01', 'repository is unavailable', true),
				($1, '2024-01-01', '2024-02-01', 'commit page limit reached for org/secret', true),
				($1, '2024-01-01', '2024-02-01', 'commit page limit reached for org/other', true),
				($1, '2024-01-01', '2024-02-01', 'commit page limit reached for a repository', true),
				($1, '2024-01-01', '2024-02-01', $2, false)`, []any{jobID, unrelated}},
	}
	for _, fixture := range fixtures {
		if _, err := conn.Exec(t.Context(), fixture.sql, fixture.args...); err != nil {
			t.Fatalf("create migration fixture %s: %v", fixture.name, err)
		}
	}

	s := openTestStore(t, options)
	reasons := func(sorted bool, query string, args ...any) []string {
		t.Helper()
		rows, err := s.db.Query(t.Context(), query, args...)
		if err != nil {
			t.Fatalf("query gap reasons: %v", err)
		}
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("collect gap reasons: %v", err)
		}
		if sorted {
			slices.Sort(got)
		}
		return got
	}

	gotCoverage := reasons(true, `SELECT gap_reason FROM sync_coverage WHERE person_id = $1`, personID)
	wantCoverage := []string{
		"", unrelated, limit,
		"commit page limit reached for a repository",
		"no verified author filter is available for a repository",
		"repository is private, a fork, or otherwise unavailable for commit scanning",
		"repository is unavailable",
	}
	slices.Sort(wantCoverage)
	if !slices.Equal(gotCoverage, wantCoverage) {
		t.Errorf("sync_coverage reasons = %q, want %q", gotCoverage, wantCoverage)
	}

	gotScanGaps := reasons(true, `SELECT gap_reason FROM collection_scan_gaps WHERE job_id = $1`, jobID)
	if want := []string{unrelated, "commit page limit reached for a repository", "repository is unavailable"}; !slices.Equal(gotScanGaps, want) {
		t.Errorf("collection_scan_gaps reasons = %q, want %q", gotScanGaps, want)
	}

	gotReport := reasons(false, `
		SELECT gap->>'reason' FROM sync_runs, jsonb_array_elements(fetch_report->'gaps') WITH ORDINALITY AS gaps(gap, position)
		WHERE id = $1 ORDER BY position`, runID)
	if want := []string{"repository is unavailable", "commit page limit reached for a repository", unrelated}; !slices.Equal(gotReport, want) {
		t.Errorf("fetch report gap reasons = %q, want %q", gotReport, want)
	}
}
