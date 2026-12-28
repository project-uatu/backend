// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func closeRecoveryUpgradeConn(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	if err := conn.Close(context.Background()); err != nil {
		t.Errorf("close recovery upgrade connection: %v", err)
	}
}

func applyMigrationPrefix(t *testing.T, options Options, through int) {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRecoveryUpgradeConn(t, conn)
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if through < 1 || through > len(migrations) {
		t.Fatalf("invalid migration prefix %d", through)
	}
	if _, err := conn.Exec(t.Context(), `CREATE TABLE schema_migrations (
		version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations[:through] {
		if _, err := conn.Exec(t.Context(), migration.sql, pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatalf("apply migration %s: %v", migration.name, err)
		}
		if _, err := conn.Exec(t.Context(), `INSERT INTO schema_migrations (version,name,checksum)
		    VALUES ($1,$2,$3)`, migration.version, migration.name, migration.checksum); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRecoveryUpgradeRestoreDrill(t *testing.T) {
	if os.Getenv("UATU_DRILL_SOCKET") == "" {
		t.Skip("requires a disposable PostgreSQL drill socket")
	}
	cmd := exec.CommandContext(t.Context(), "bash", "../../test/e2e/recovery_upgrade_restore.sh")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("recovery upgrade restore: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}

func TestRecoveryUpgradeFreshInstall(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	if err := Migrate(t.Context(), options); err != nil {
		t.Fatal(err)
	}
	s, err := Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var admitted bool
	var receipts int
	if err := s.db.QueryRow(t.Context(), `SELECT admitted FROM privacy_runtime_status`).Scan(&admitted); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM privacy_upgrade_authorizations`).Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if !admitted || receipts != 0 {
		t.Fatalf("fresh install admitted=%t receipts=%d", admitted, receipts)
	}
}

func TestRecoveryUpgradeAlreadyEnrolledNeedsNoAuthorization(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	applyMigrationPrefix(t, options, 27)
	if err := Migrate(t.Context(), options); err != nil {
		t.Fatal(err)
	}
	s, err := Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var receipts int
	var admitted bool
	if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM privacy_upgrade_authorizations`).Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(t.Context(), `SELECT admitted FROM privacy_runtime_status`).Scan(&admitted); err != nil {
		t.Fatal(err)
	}
	if receipts != 0 || !admitted {
		t.Fatalf("already enrolled upgrade receipts=%d admitted=%t", receipts, admitted)
	}
}

func TestRecoveryUpgradeRequiresAuthorization(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	applyMigrationPrefix(t, options, 26)
	if err := Migrate(t.Context(), options); !errors.Is(err, ErrUpgradeAuthorizationRequired) {
		t.Fatalf("Migrate without authorization = %v", err)
	}
	if err := Migrate(t.Context(), options); !errors.Is(err, ErrUpgradeAuthorizationRequired) {
		t.Fatalf("retry without authorization = %v", err)
	}
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRecoveryUpgradeConn(t, conn)
	var version int
	var runtimeExists, authorizationExists bool
	if err := conn.QueryRow(t.Context(), `SELECT max(version),
	    to_regclass('privacy_runtime') IS NOT NULL,
	    to_regclass('privacy_upgrade_authorizations') IS NOT NULL FROM schema_migrations`).Scan(&version, &runtimeExists, &authorizationExists); err != nil {
		t.Fatal(err)
	}
	if version != 26 || runtimeExists || authorizationExists {
		t.Fatalf("failed migration left version=%d runtime=%t authorization=%t", version, runtimeExists, authorizationExists)
	}
	if _, err := Open(t.Context(), options); !errors.Is(err, ErrSchemaIncompatible) {
		t.Fatalf("Open unapproved upgrade = %v", err)
	}
}

func TestRecoveryUpgradeRejectsInvalidAuthorization(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	for _, authorization := range []*UpgradeAuthorization{
		{Purpose: "other", TicketID: uuid.New()},
		{Purpose: "live"},
	} {
		options.UpgradeAuthorization = authorization
		if err := Migrate(t.Context(), options); !errors.Is(err, ErrInvalidUpgradeAuthorization) {
			t.Fatalf("Migrate with invalid authorization = %v", err)
		}
	}
}

func TestRecoveryUpgradeLiveAuthorization(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	applyMigrationPrefix(t, options, 26)
	ticket := uuid.New()
	options.UpgradeAuthorization = &UpgradeAuthorization{Purpose: "live", TicketID: ticket}
	if err := Migrate(t.Context(), options); err != nil {
		t.Fatal(err)
	}
	s, err := Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	var purpose string
	var receiptTicket, instance uuid.UUID
	var admitted bool
	if err := s.db.QueryRow(t.Context(), `SELECT purpose,ticket_id,instance_id FROM privacy_upgrade_authorizations`).Scan(&purpose, &receiptTicket, &instance); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(t.Context(), `SELECT admitted FROM privacy_runtime_status`).Scan(&admitted); err != nil {
		t.Fatal(err)
	}
	if purpose != "live" || receiptTicket != ticket || instance == uuid.Nil || !admitted {
		t.Fatalf("live receipt purpose=%q ticket=%s instance=%s admitted=%t", purpose, receiptTicket, instance, admitted)
	}
	if _, err := s.db.Exec(t.Context(), `UPDATE privacy_upgrade_authorizations SET purpose='recovery'`); err == nil {
		t.Fatal("upgrade receipt was mutable")
	}
	s.Close()
	if err := Migrate(t.Context(), options); err != nil {
		t.Fatalf("repeat authorized migration: %v", err)
	}
	options.UpgradeAuthorization = nil
	if err := Migrate(t.Context(), options); err != nil {
		t.Fatalf("repeat enrolled migration: %v", err)
	}
	options.UpgradeAuthorization = &UpgradeAuthorization{Purpose: "live", TicketID: uuid.New()}
	if err := Migrate(t.Context(), options); !errors.Is(err, ErrInvalidUpgradeAuthorization) {
		t.Fatalf("renewed enrollment authorization = %v", err)
	}
}

func setupRecoveryUpgrade(t *testing.T) (Options, func(), uuid.UUID, uuid.UUID, uuid.UUID) {
	t.Helper()
	options, cleanup := testDatabase(t)
	applyMigrationPrefix(t, options, 26)
	upgradeTicket := uuid.New()
	options.UpgradeAuthorization = &UpgradeAuthorization{Purpose: "recovery", TicketID: upgradeTicket}
	if err := Migrate(t.Context(), options); err != nil {
		cleanup()
		t.Fatal(err)
	}
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	defer closeRecoveryUpgradeConn(t, conn)
	var installation, instance, ticket uuid.UUID
	if err := conn.QueryRow(t.Context(), `SELECT installation_id,instance_id,ticket_id FROM privacy_upgrade_authorizations`).Scan(&installation, &instance, &ticket); err != nil {
		cleanup()
		t.Fatal(err)
	}
	return options, cleanup, installation, instance, ticket
}

func insertRecoveryApproval(t *testing.T, options Options, installation, instance, ticket uuid.UUID) {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRecoveryUpgradeConn(t, conn)
	backup := uuid.New()
	if _, err := conn.Exec(t.Context(), `INSERT INTO privacy_backups
	    (backup_id,chain_id,installation_id,revision,captured_at,sha256)
	    SELECT $1,$1,installation_id,revision,now()-interval '1 day',repeat('a',64)
	    FROM privacy_installation WHERE installation_id=$2`, backup, installation); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(t.Context(), `INSERT INTO privacy_recovery_approvals
	    (verification_id,installation_id,revision,backup_id,instance_id,ticket_id)
	    VALUES ($1,$2,0,$3,$4,$5)`, uuid.New(), installation, backup, instance, ticket); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryUpgradeRequiresSeparateApproval(t *testing.T) {
	options, cleanup, installation, instance, upgradeTicket := setupRecoveryUpgrade(t)
	defer cleanup()
	insertRecoveryApproval(t, options, installation, instance, upgradeTicket)
	if _, err := Open(t.Context(), options); !errors.Is(err, ErrRecoveryFenced) {
		t.Fatalf("same-ticket recovery approval = %v", err)
	}
}

func TestRecoveryUpgradeApprovalAdmitsMatchingInstance(t *testing.T) {
	options, cleanup, installation, _, _ := setupRecoveryUpgrade(t)
	defer cleanup()
	if _, err := Open(t.Context(), options); !errors.Is(err, ErrRecoveryFenced) {
		t.Fatalf("recovery migration was admitted before approval: %v", err)
	}
	var finalInstance uuid.UUID
	conn, err := pgx.Connect(t.Context(), options.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRecoveryUpgradeConn(t, conn)
	if _, err := conn.Exec(t.Context(), `REFRESH MATERIALIZED VIEW privacy_database_instance`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(t.Context(), `UPDATE privacy_runtime SET instance_id=(SELECT instance_id FROM privacy_database_instance)`); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(t.Context(), `SELECT instance_id FROM privacy_database_instance`).Scan(&finalInstance); err != nil {
		t.Fatal(err)
	}
	insertRecoveryApproval(t, options, installation, uuid.New(), uuid.New())
	if _, err := Open(t.Context(), options); !errors.Is(err, ErrRecoveryFenced) {
		t.Fatalf("wrong-instance recovery approval = %v", err)
	}
	insertRecoveryApproval(t, options, installation, finalInstance, uuid.New())
	s, err := Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
}
