// SPDX-License-Identifier: Apache-2.0

// Package store persists Uatu data in PostgreSQL.
package store

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	commitpkg "github.com/project-uatu/backend/internal/commit"
)

// Bound individual operations, including pool waits. A collection page can
// write hundreds of events, so it gets a separate budget from lease updates.
const (
	operationTimeout = 30 * time.Second
	batchTimeout     = 2 * time.Minute
)

const (
	// SourceGitHubHistory identifies person-centric GitHub activity collection.
	SourceGitHubHistory = "github_history"
	// SourceGitHubCommits identifies GitHub commit collection.
	SourceGitHubCommits = "github_commits"
)

// UpgradeAuthorization authorizes the first recovery-fence enrollment of an
// existing database. Purpose is either "live" or "recovery"; TicketID identifies
// the operator's external authorization record.
type UpgradeAuthorization struct {
	Purpose  string
	TicketID uuid.UUID
}

// Options configures the PostgreSQL connection pool.
type Options struct {
	URL            string
	SSLMode        string
	MinConns       int32
	MaxConns       int32
	ConnectTimeout time.Duration
	// CommitMaxRepos is the repository selection limit used when scheduling
	// commit scans. Zero uses the connector default.
	CommitMaxRepos int
	// UpgradeAuthorization is required only when migration 027 is first
	// applied to an existing database. It is not used for fresh or enrolled
	// databases.
	UpgradeAuthorization *UpgradeAuthorization
}

// Store persists source data and person-centric contribution history.
type Store struct {
	db             *pgxpool.Pool
	commitMaxRepos int
}

// ErrSchemaIncompatible reports that the database schema lacks migrations the
// running binary requires.
var ErrSchemaIncompatible = errors.New("database schema is not compatible with this release")

// ErrRecoveryFenced means the database has no approval for this instance.
var ErrRecoveryFenced = errors.New("database is fenced pending offline recovery and operator approval")

// ErrUpgradeAuthorizationRequired means an existing database cannot enroll
// without an explicit live or recovery authorization.
var ErrUpgradeAuthorizationRequired = errors.New("database upgrade requires explicit live or recovery authorization")

// ErrInvalidUpgradeAuthorization means an authorization has an unknown purpose
// or missing ticket.
var ErrInvalidUpgradeAuthorization = errors.New("invalid database upgrade authorization")

// Open connects to PostgreSQL and verifies that the schema contains every
// migration this release needs. It never changes the schema; run Migrate first.
// A schema that is newer than this release is accepted so that old replicas
// keep serving during a rolling upgrade.
func Open(ctx context.Context, options Options) (*Store, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if options.CommitMaxRepos == 0 {
		options.CommitMaxRepos = commitpkg.DefaultMaxRepositories
	}
	if options.CommitMaxRepos < 1 {
		return nil, errors.New("commit repository limit must be positive")
	}
	pool, err := openPool(ctx, options, true)
	if err != nil {
		return nil, err
	}
	if err := checkSchema(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{db: pool, commitMaxRepos: options.CommitMaxRepos}, nil
}

// Migrate applies pending schema migrations under a database-wide lock, so
// concurrent callers are serialized, and then closes its connections.
func Migrate(ctx context.Context, options Options) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	pool, err := openPool(ctx, options, false)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate(ctx, pool, options.UpgradeAuthorization); err != nil {
		return fmt.Errorf("migrate PostgreSQL database: %w", err)
	}
	return nil
}

// Ready reports whether the database is reachable and has a compatible schema.
func (s *Store) Ready(ctx context.Context) error {
	return checkSchema(ctx, s.db)
}

// Recheck every checkout, including existing connections after a database
// replacement. External fencing must drain operations already in flight.
func checkAdmission(ctx context.Context, conn *pgx.Conn) (bool, error) {
	var admitted bool
	if err := conn.QueryRow(ctx, `SELECT admitted FROM privacy_runtime_status`).Scan(&admitted); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			return false, fmt.Errorf("%w: runtime status is missing; run uatu migrate on a trusted database", ErrSchemaIncompatible)
		}
		return false, fmt.Errorf("check recovery approval: %w", err)
	}
	if !admitted {
		return false, ErrRecoveryFenced
	}
	return true, nil
}

func openPool(ctx context.Context, options Options, runtime bool) (*pgxpool.Pool, error) {
	if options.URL == "" {
		return nil, errors.New("UATU_DATABASE_URL is required")
	}
	if options.MinConns < 0 || options.MaxConns <= 0 || options.MaxConns < options.MinConns {
		return nil, errors.New("database connection limits must satisfy 0 <= min <= max and max > 0")
	}
	if options.ConnectTimeout <= 0 {
		return nil, errors.New("database connect timeout must be positive")
	}
	databaseURL, err := withDefaultSSLMode(options.URL, options.SSLMode)
	if err != nil {
		return nil, err
	}
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL database URL")
	}
	config.MinConns = options.MinConns
	config.MaxConns = options.MaxConns
	config.ConnConfig.ConnectTimeout = options.ConnectTimeout
	if runtime {
		config.PrepareConn = checkAdmission
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("configure PostgreSQL connection pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return pool, nil
}

func withDefaultSSLMode(databaseURL, sslMode string) (string, error) {
	parsed, err := url.Parse(databaseURL)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
		return "", errors.New("UATU_DATABASE_URL must be a PostgreSQL URL")
	}
	if parsed.Query().Has("sslmode") {
		return databaseURL, nil
	}
	if sslMode == "" {
		sslMode = "verify-full"
	}
	query := parsed.Query()
	query.Set("sslmode", sslMode)
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

// Close releases the underlying database connection pool.
func (s *Store) Close() {
	s.db.Close()
}
