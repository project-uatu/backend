// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/store"
)

// Exercise the authenticated handler and PostgreSQL store without a listener.
// The shell drill transfers only the reconciled public schema to the final DB.
func TestDeletionAPIRestore(t *testing.T) {
	socket := os.Getenv("UATU_DRILL_SOCKET")
	if socket == "" {
		t.Skip("requires a disposable PostgreSQL drill socket")
	}
	if !filepath.IsAbs(socket) {
		t.Fatal("expected absolute drill socket path")
	}
	user := os.Getenv("PGUSER")
	if user == "" {
		user = "postgres"
	}
	ctx := t.Context()
	u := url.URL{Scheme: "postgres", User: url.User(user), Path: "/postgres"}
	q := url.Values{"host": {socket}, "sslmode": {"disable"}}
	u.RawQuery = q.Encode()
	admin, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := admin.Close(ctx); err != nil {
			t.Errorf("close drill connection: %v", err)
		}
	}()
	sql := func(stmt string, args ...any) {
		t.Helper()
		if _, err := admin.Exec(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	schema := "uatu_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	sql("CREATE SCHEMA " + schema)
	defer func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	}()
	sql("SET search_path TO " + schema)
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	opts := store.Options{URL: u.String(), SSLMode: "disable", MaxConns: 4, ConnectTimeout: 5 * time.Second}
	if err := store.Migrate(ctx, opts); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	person := uuid.New()
	other := uuid.New()
	sql(`INSERT INTO persons (id,display_name) VALUES ($1,'Private Name'),($2,'Other')`, person, other)
	forge, _, err := db.ForgeForHost(ctx, "github.com")
	if err != nil {
		t.Fatal(err)
	}
	raw := uuid.New()
	sql(`INSERT INTO identity_keys (id,forge_instance_id,kind,value,normalized_value)
	     VALUES (gen_random_uuid(),$1,'login','fixture','fixture');
	     INSERT INTO identity_claims (id,identity_key_id,person_id,method,disposition)
	     SELECT gen_random_uuid(),id,$2,'fixture','accepted' FROM identity_keys;
	     INSERT INTO identity_assignments (identity_key_id,person_id,claim_id)
	     SELECT identity_key_id,person_id,id FROM identity_claims;
	     INSERT INTO raw_events (id,forge_instance_id,external_id,source_key,kind,occurred_at,payload,payload_schema_version,actor_keys)
	     VALUES ($3,$1,'drill-event','github_history','change',now(),'{}',1,
	         jsonb_build_array(jsonb_build_object('role','author','key',jsonb_build_object(
	             'identity_key',jsonb_build_object('kind','login','value','fixture'),'forge_instance_id',$1::uuid))));
	     INSERT INTO raw_event_actor_keys VALUES ($3,'login',$1,'fixture');
	     INSERT INTO normalized_events (id,raw_event_id,normalizer_version,action_key,kind,occurred_at,project)
	     VALUES (gen_random_uuid(),$3,1,'opened','issue_opened',now(),'private/repo');
	     INSERT INTO event_people (normalized_event_id,person_id,role,occurred_at,identity_claim_id)
	     SELECT n.id,$2,'author',n.occurred_at,c.id FROM normalized_events n CROSS JOIN identity_claims c;
	     INSERT INTO jobs (id,person_id,forge_instance_id,source_key,status)
	     VALUES (gen_random_uuid(),$2,$1,'github_history','queued')`,
		pgx.QueryExecModeSimpleProtocol, forge.ID, person, raw)

	options := testOptions()
	options.EnableDeletions = true
	handler := NewHandler(db, testLogger(), options)
	base := "/v1/persons/" + person.String()
	request := func(path, key, body string, status int) string {
		t.Helper()
		method := http.MethodGet
		if key != "" {
			method = http.MethodPost
		}
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+testAPIKey)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: expected %d, got %d %s", path, status, w.Code, w.Body)
		}
		return w.Body.String()
	}
	export, _, err := db.CreatePrivacyExport(ctx, store.IdentityOperationInput{PersonID: person, IdempotencyKey: "export"},
		store.ExportRequest{Purpose: "drill", Recipient: "team", Format: "json", From: time.Now().Add(-time.Hour), To: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	download := base + "/exports/" + export.ExportID.String() + "/downloads"
	request(download, "download", "", 200)
	// Seed an old takedown through the real ledger and revocation triggers.
	sql(`INSERT INTO identity_operations (id,kind,person_id,idempotency_key,request_hash,actor,normalizer_version)
	     VALUES (gen_random_uuid(),'takedown',$1,'remove',repeat('a',64),'drill',1000);
	     INSERT INTO privacy_states (person_id,takedown_at,retention_policy,deletion_state,legal_hold_until)
	     VALUES ($1,now()-interval '366 days','{"derived_days":30,"raw_days":90,"audit_days":365,"backup_days":35}',
	             'takedown_pending',now()+interval '1 day');
	     UPDATE normalized_events SET is_current=false;
	     UPDATE jobs SET status='canceled'`, pgx.QueryExecModeSimpleProtocol, person)
	const held = `{"reason":"case","expected_version":1}`
	const released = `{"reason":"case","expected_version":2}`
	path := base + "/deletions"
	paused := request(path, "pause", held, 201)
	if !strings.Contains(paused, `"outcome":"held"`) {
		t.Fatal("hold ignored")
	}
	request(base+"/retention", "release", `{"expected_version":1,"release_hold":true,"reason":"case"}`, 201)
	request(path, "stale", held, 409)
	request(base+"/deletion-checks", "observe", released, 201)
	request(path, "observe", released, 409)
	var retained bool
	if err := admin.QueryRow(ctx, `SELECT display_name IS NOT NULL AND EXISTS (SELECT 1 FROM raw_events)
		FROM persons WHERE id=$1`, person).Scan(&retained); err != nil || !retained {
		t.Fatalf("held data lost before deletion: %v", err)
	}
	var final, finalKey string
	for i, want := range []string{"derived_complete", "more", "more", "more", "complete"} {
		key := uuid.NewString()
		finalKey = key
		final = request(path, key, released, 201)
		var result struct {
			Data store.DeletionReceipt `json:"data"`
		}
		if err := json.Unmarshal([]byte(final), &result); err != nil || result.Data.Outcome != want ||
			result.Data.OperationID == uuid.Nil || request(path, key, released, 200) != final {
			t.Fatalf("batch %d: %s, want %s", i, final, want)
		}
	}
	var cleared bool
	if err := admin.QueryRow(ctx, `SELECT display_name IS NULL FROM persons WHERE id=$1`, person).Scan(&cleared); err != nil || !cleared {
		t.Fatalf("completed deletion retained profile name: %v", err)
	}
	cmd := exec.CommandContext(ctx, "bash", "../../test/e2e/derived_restore.sh", schema, "api")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("API restore: %v\n%s", err, out)
	}
	approved := schema + "_approved"
	defer func() {
		if _, err := admin.Exec(context.Background(), "DROP DATABASE "+approved); err != nil {
			t.Errorf("drop approved database: %v", err)
		}
	}()
	u.Path = "/" + approved
	q.Del("search_path")
	u.RawQuery = q.Encode()
	opts.URL = u.String()
	restored, err := store.Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	handler = NewHandler(restored, testLogger(), options)
	if request(path, "pause", held, 200) != paused || request(path, finalKey, released, 200) != final {
		t.Fatal("receipt changed after expiration and recovery")
	}
	request(base, "", "", 404)
	request(download, "download", "", 404)
	request("/v1/persons/"+other.String(), "", "", 200)
	if strings.Contains(request("/v1/projects", "", "", 200), "private/repo") {
		t.Fatal("erased project reappeared")
	}
	if _, found, err := restored.ClaimCollectionJob(ctx, "drill", time.Minute); err != nil || found {
		t.Fatalf("collection after restore: %t, %v", found, err)
	}
	if _, found, err := restored.ClaimNormalizationJob(ctx, "drill", 1, time.Minute); err != nil || found {
		t.Fatalf("normalization after restore: %t, %v", found, err)
	}
	if err := restored.ReplaceNormalizedActions(ctx, raw, 2, []store.NormalizedActionInput{{
		ActionKey: "opened", Kind: "issue_opened", OccurredAt: time.Now(),
	}}); err == nil {
		t.Fatal("recreated erased action")
	}
}
