// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
)

// Exercise the actual identity writers on the source and the ordinary store
// readers and workers on a different, disposable restored database.
func TestIdentityMoveRestore(t *testing.T) {
	socket := os.Getenv("UATU_DRILL_SOCKET")
	if socket == "" {
		t.Skip("requires a disposable PostgreSQL drill socket")
	}
	if !filepath.IsAbs(socket) || strings.ContainsAny(socket, ",\n") {
		t.Fatal("expected one absolute socket directory")
	}
	for _, kind := range []string{"split", "merge"} {
		t.Run(kind, func(t *testing.T) { drillIdentityMove(t, socket, kind) })
	}
}

func drillIdentityMove(t *testing.T, socket, kind string) {
	t.Helper()
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	other := newAssignedPerson(t, f.s, f.forge, "Unrelated", "other")
	saveLinkedEvent(t, f.s, f.forge, "unrelated", "org/repo", other.as("author"))
	var target uuid.UUID
	if kind == "merge" {
		person, err := f.s.CreatePerson(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		target = person.ID
		if _, err := f.s.TrackGitHubAccountForPerson(ctx, f.person.ID, f.forge.ID, GitHubAccount{
			AccountID: "123", Login: "octocat", NodeID: "fixture", AccountCreatedAt: f.occurredAt,
		}); err != nil {
			t.Fatal(err)
		}
	} else {
		if _, err := f.s.ClaimIdentity(ctx, IdentityClaimInput{
			IdentityKey: IdentityKey{Kind: "email", Value: "retained@example.org", Normalized: "retained@example.org"},
			PersonID:    f.person.ID, Method: "test", Disposition: "accepted",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO jobs (id,person_id,forge_instance_id,source_key,status,lease_owner,lease_expires_at,fencing_token)
		VALUES (gen_random_uuid(),$1,$2,'github_history','running','old',now()+interval '1 hour',gen_random_uuid());
		INSERT INTO normalization_jobs (raw_event_id,normalizer_version) VALUES ($3,1)`,
		pgx.QueryExecModeSimpleProtocol, f.person.ID, f.forge.ID, f.rawEventID); err != nil {
		t.Fatal(err)
	}
	stale, found, err := f.s.ClaimNormalizationJob(ctx, "old", 1, time.Hour)
	if err != nil || !found {
		t.Fatalf("claim before backup: %t, %v", found, err)
	}
	receipt, _, err := f.s.CreatePrivacyExport(ctx, IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "export"},
		ExportRequest{Purpose: "drill", Recipient: "team", Format: "json", From: f.occurredAt.Add(-time.Hour), To: f.occurredAt.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	download := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "download"}
	if _, _, err := f.s.DownloadPrivacyExport(ctx, download, receipt.ExportID); err != nil {
		t.Fatal(err)
	}
	var schema, installation, captured string
	if err := f.s.db.QueryRow(ctx, `SELECT current_schema(),installation_id::text,clock_timestamp()::text
		FROM privacy_installation`).Scan(&schema, &installation, &captured); err != nil {
		t.Fatal(err)
	}
	db := "uatu_move_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	env := slices.DeleteFunc(os.Environ(), func(v string) bool {
		return strings.HasPrefix(v, "PGHOSTADDR=") || strings.HasPrefix(v, "PGSERVICE=")
	})
	env = append(env, "PGHOST="+socket, "PGDATABASE=postgres")
	if os.Getenv("PGUSER") == "" {
		env = append(env, "PGUSER=postgres")
	}
	run := func(wantError, program string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, program, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if (err != nil) != (wantError != "") || !strings.Contains(string(out), wantError) {
			t.Fatalf("%s: %v, expected %q\n%s", program, err, wantError, out)
		}
		return strings.TrimSpace(string(out))
	}
	dir := t.TempDir()
	dump := func(name string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		run("", "pg_dump", "-Fc", "--no-privileges", "--schema="+schema, "-f", path, "postgres")
		return path
	}
	candidate := dump("candidate.dump")
	data, err := os.ReadFile(candidate)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	backup := uuid.New()
	if _, err := f.s.db.Exec(ctx, `INSERT INTO privacy_backups (backup_id,chain_id,installation_id,revision,captured_at,sha256)
		SELECT $1,$1,installation_id,revision,$2::text::timestamptz,$3 FROM privacy_installation`, backup, captured, digest); err != nil {
		t.Fatal(err)
	}
	op := IdentityOperationInput{IdempotencyKey: "move"}
	var operation uuid.UUID
	if kind == "merge" {
		result, _, err := f.s.ExecuteIdentityMerge(ctx, IdentityMergeInput{Operation: op, PersonID: f.person.ID, TargetPersonID: target})
		if err != nil {
			t.Fatal(err)
		}
		operation = result.OperationID
	} else {
		result, _, err := f.s.ExecuteIdentitySplit(ctx, IdentitySplitInput{Operation: op, PersonID: f.person.ID,
			Keys: []IdentityKey{{Kind: "login", Value: "octocat", ForgeInstanceID: &f.forge.ID}}})
		if err != nil {
			t.Fatal(err)
		}
		target, operation = result.TargetPersonID, result.OperationID
	}
	hold := time.Now().Add(time.Hour)
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{Operation: IdentityOperationInput{IdempotencyKey: "remove"},
		PersonID: target, LegalHoldUntil: &hold, Reason: "drill"}); err != nil {
		t.Fatal(err)
	}
	authority := dump("authority.dump")
	create := func(name string) {
		t.Helper()
		run("", "createdb", name)
		t.Cleanup(func() {
			cmd := exec.CommandContext(context.Background(), "dropdb", "-h", socket, name)
			cmd.Env = env
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("drop drill database: %v\n%s", err, out)
			}
		})
	}
	create(db)
	sql := func(query string) {
		t.Helper()
		run("", "psql", "-X", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", query)
	}
	load := func(path string) {
		t.Helper()
		run("", "pg_restore", "--exit-on-error", "--no-owner", "--no-privileges", "-d", db, path)
	}
	load(authority)
	sql("ALTER SCHEMA " + pgx.Identifier{schema}.Sanitize() + " RENAME TO uatu_authority")
	load(candidate)
	sql("ALTER SCHEMA public RENAME TO empty_schema; ALTER SCHEMA " + pgx.Identifier{schema}.Sanitize() + " RENAME TO public")
	reconcile := func(wantError string) {
		t.Helper()
		run(wantError, "psql", "-X", "-d", db, "-v", "installation_id="+installation, "-v", "revision=1",
			"-v", "backup_id="+backup.String(), "-v", "sha256="+digest, "-f", "recovery/reconcile.sql")
	}
	sql(`CREATE TABLE saved_receipt AS SELECT id,result FROM uatu_authority.identity_operations WHERE kind IN ('merge','split');
	     UPDATE uatu_authority.identity_operations SET result = '{}' WHERE kind IN ('merge','split')`)
	reconcile("identity mapping requires manual review")
	sql(`UPDATE uatu_authority.identity_operations o SET result = s.result FROM saved_receipt s WHERE s.id = o.id;
	     DROP TABLE saved_receipt;
	     CREATE TABLE saved_claims AS SELECT * FROM uatu_authority.privacy_ledger_claims;
	     ALTER TABLE uatu_authority.privacy_ledger_claims DISABLE TRIGGER protect_privacy_claims;
	     DELETE FROM uatu_authority.privacy_ledger_claims WHERE claim_id IN (
	         SELECT id FROM uatu_authority.identity_claims WHERE disposition = 'superseded');
	     ALTER TABLE uatu_authority.privacy_ledger_claims ENABLE TRIGGER protect_privacy_claims`)
	reconcile("identity mapping requires manual review")
	sql(`INSERT INTO uatu_authority.privacy_ledger_claims SELECT * FROM saved_claims ON CONFLICT DO NOTHING;
	     DROP TABLE saved_claims; ALTER TABLE jobs ADD CONSTRAINT drill_interrupt CHECK (status <> 'canceled')`)
	reconcile("drill_interrupt")
	sql(`DO $$ BEGIN IF EXISTS (SELECT 1 FROM identity_operations WHERE kind IN ('merge','split'))
	     OR EXISTS (SELECT 1 FROM privacy_states) OR NOT EXISTS (SELECT 1 FROM privacy_exports)
	     THEN RAISE EXCEPTION 'partial replay'; END IF; END $$;
	     ALTER TABLE jobs DROP CONSTRAINT drill_interrupt`)
	reconcile("")
	first := run("", "psql", "-XAt", "-d", db, "-c", "SELECT verification_id FROM privacy_recovery_check WHERE NOT repeated")
	reconcile("")
	verification := run("", "psql", "-XAt", "-d", db, "-c", "SELECT verification_id FROM privacy_recovery_check WHERE repeated")
	if first == "" || verification == "" || first == verification {
		t.Fatal("missing distinct verification passes")
	}
	u, err := url.Parse(os.Getenv("UATU_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	options := func() Options {
		u.Path = "/" + db
		return Options{URL: u.String(), SSLMode: "disable", MaxConns: 4, ConnectTimeout: 5 * time.Second}
	}
	fenced := func() {
		t.Helper()
		store, err := Open(ctx, options())
		if store != nil {
			store.Close()
		}
		if !errors.Is(err, ErrRecoveryFenced) {
			t.Fatalf("expected recovery fence, got %v", err)
		}
	}
	approve := func(id, instance, wantError string) {
		t.Helper()
		run(wantError, "psql", "-X", "-d", db, "-v", "installation_id="+installation, "-v", "revision=1",
			"-v", "backup_id="+backup.String(), "-v", "sha256="+digest, "-v", "verification_id="+id,
			"-v", "instance_id="+instance, "-v", "ticket_id="+uuid.NewString(), "-f", "recovery/approve.sql")
	}
	instanceQuery := "SELECT instance_id FROM privacy_database_instance"
	staging := run("", "psql", "-XAt", "-d", db, "-c", instanceQuery)
	fenced()
	approve(verification, staging, "not eligible")
	final := filepath.Join(dir, "verified.dump")
	run("", "pg_dump", "-Fc", "--no-privileges", "--schema=public", "-f", final, db)
	db += "_final"
	create(db)
	// Staging's renamed schema is a user-created public schema, so this
	// archive includes CREATE SCHEMA public.
	sql("DROP SCHEMA public")
	load(final)
	instance := run("", "psql", "-XAt", "-d", db, "-c", instanceQuery)
	fenced()
	if err := Migrate(ctx, options()); err != nil {
		t.Fatal(err)
	}
	fenced()
	approve(first, instance, "verification or authority mismatch")
	approve(verification, staging, "verification or authority mismatch")
	fenced()
	approve(verification, instance, "")
	approve(verification, instance, "verification or authority mismatch")
	approved := filepath.Join(dir, "approved.dump")
	run("", "pg_dump", "-Fc", "--no-privileges", "--schema=public", "-f", approved, db)
	liveDB := db
	db += "_copy"
	create(db)
	sql("DROP SCHEMA public")
	load(approved)
	fenced()
	copyID := run("", "psql", "-XAt", "-d", db, "-c", instanceQuery)
	approve(verification, copyID, "verification or authority mismatch")
	db = liveDB
	restored, err := Open(ctx, options())
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if _, _, err := restored.DownloadPrivacyExport(ctx, download, receipt.ExportID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pre-move download replay: %v", err)
	}
	if kind == "merge" {
		got, replay, err := restored.ExecuteIdentityMerge(ctx, IdentityMergeInput{Operation: op, PersonID: f.person.ID, TargetPersonID: target})
		if err != nil || !replay || got.OperationID != operation {
			t.Fatalf("merge retry: %+v, %t, %v", got, replay, err)
		}
	} else {
		got, replay, err := restored.ExecuteIdentitySplit(ctx, IdentitySplitInput{Operation: op, PersonID: f.person.ID,
			Keys: []IdentityKey{{Kind: "login", Value: "octocat", ForgeInstanceID: &f.forge.ID}}})
		if err != nil || !replay || got.OperationID != operation || got.TargetPersonID != target {
			t.Fatalf("split retry: %+v, %t, %v", got, replay, err)
		}
	}
	verifyMovedIdentity(t, restored, f, kind, target, other.person.ID, operation, stale)
}

func verifyMovedIdentity(t *testing.T, s *Store, f identityNormalizationFixture, kind string, target, other, operation uuid.UUID, stale NormalizationClaim) {
	t.Helper()
	ctx := t.Context()
	if _, err := s.APIPersonByID(ctx, target); !errors.Is(err, ErrNotFound) {
		t.Fatalf("target visible: %v", err)
	}
	_, err := s.APIPersonByID(ctx, f.person.ID)
	if kind == "merge" && !errors.Is(err, ErrNotFound) || kind == "split" && err != nil {
		t.Fatalf("source visibility: %v", err)
	}
	if kind == "split" && countRows(t, s, `SELECT count(*) FROM identity_assignments ia JOIN identity_keys k
	    ON k.id = ia.identity_key_id WHERE ia.person_id = $1 AND k.kind = 'email'`, f.person.ID) != 1 {
		t.Fatal("split removed retained identity")
	}
	if kind == "merge" && countRows(t, s, `SELECT count(*) FROM source_accounts WHERE person_id = $1`, target) != 1 {
		t.Fatal("account did not follow merge")
	}
	if countRows(t, s, `SELECT count(*) FROM identity_assignments ia JOIN identity_keys k ON k.id = ia.identity_key_id
	    JOIN privacy_states ps ON ps.person_id = ia.person_id WHERE ia.person_id = $1 AND k.normalized_value = 'octocat'
	    AND ps.legal_hold_until > now() AND EXISTS (SELECT 1 FROM raw_events WHERE id = $2)`, target, f.rawEventID) != 1 {
		t.Fatal("assignment or held original missing")
	}
	if _, found, err := s.ClaimCollectionJob(ctx, "worker", time.Minute); err != nil || found {
		t.Fatalf("restored collection work: %t, %v", found, err)
	}
	actions := []event.Action{{Key: "opened", Kind: "issue_opened", OccurredAt: f.occurredAt}}
	if err := s.CompleteNormalization(ctx, stale, actions); err == nil {
		t.Fatal("pre-move lease was accepted")
	}
	claim, found, err := s.ClaimIdentityNormalizationJob(ctx, "worker", time.Minute)
	if err != nil || !found || claim.IdentityOperationID != operation {
		t.Fatalf("replacement generation: %t, %v", found, err)
	}
	if err := s.CompleteNormalization(ctx, claim, actions); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, `SELECT count(*) FROM event_people ep JOIN normalized_events n ON n.id = ep.normalized_event_id
	    WHERE n.is_current AND ep.person_id IN ($1,$2)`, target, f.person.ID) != 0 {
		t.Fatal("moved activity was restored")
	}
	if countRows(t, s, `SELECT count(*) FROM event_people ep JOIN normalized_events n ON n.id = ep.normalized_event_id
	    WHERE n.is_current AND ep.person_id = $1`, other) != 1 {
		t.Fatal("unrelated contribution lost")
	}
	if people, _, err := s.ProjectContributors(ctx, "github.com", "org/repo", nil, 10); err != nil || len(people) != 1 || people[0].ID != other {
		t.Fatalf("moved project activity: %+v, %v", people, err)
	}
}
