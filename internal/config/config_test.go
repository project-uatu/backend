// SPDX-License-Identifier: Apache-2.0

package config

import (
	"reflect"
	"testing"
	"time"
)

func TestParseUsers_usesArgumentsOrFallback(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		fallback []string
		want     []string
		wantErr  bool
	}{
		{name: "arguments", args: []string{"alice", " bob "}, fallback: []string{"ignored"}, want: []string{"alice", "bob"}},
		{name: "fallback", fallback: []string{"alice,bob"}, want: []string{"alice", "bob"}},
		{name: "empty", args: []string{" ", ""}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseUsers(tt.args, tt.fallback)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseUsers error = %v, wantErr %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ParseUsers = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestLoad_readsEnvironment(t *testing.T) {
	t.Setenv("UATU_DATABASE_URL", "postgres://uatu:secret@localhost/uatu")
	t.Setenv("UATU_DB_SSLMODE", "verify-full")
	t.Setenv("UATU_DB_MIN_CONNS", "1")
	t.Setenv("UATU_DB_MAX_CONNS", "12")
	t.Setenv("UATU_DB_CONNECT_TIMEOUT", "3s")
	t.Setenv("UATU_ADDR", "127.0.0.1:4000")
	t.Setenv("UATU_API_KEY", "01234567890123456789012345678901")
	t.Setenv("UATU_CORS_ORIGINS", "https://app.example, http://localhost:3000")
	t.Setenv("GITHUB_TOKEN", "test-token")
	t.Setenv("UATU_USERS", "alice, bob")
	t.Setenv("UATU_COMMIT_MAX_REPOS", "75")
	t.Setenv("UATU_COMMIT_MAX_PAGES", "30")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.DatabaseURL != "postgres://uatu:secret@localhost/uatu" ||
		got.DatabaseSSLMode != "verify-full" ||
		got.DatabaseMinConns != 1 || got.DatabaseMaxConns != 12 ||
		got.DatabaseConnectTimeout != 3*time.Second ||
		got.Address != "127.0.0.1:4000" ||
		got.APIKey != "01234567890123456789012345678901" ||
		!reflect.DeepEqual(got.CORSOrigins, []string{"https://app.example", "http://localhost:3000"}) ||
		got.GitHubToken != "test-token" ||
		got.CommitMaxRepos != 75 || got.CommitMaxPages != 30 ||
		!reflect.DeepEqual(got.Users, []string{"alice", "bob"}) {
		t.Errorf("Load mismatch: databaseURLMatches=%t apiKeyMatches=%t gitHubTokenMatches=%t; non-secret values: databaseSSLMode=%q databaseMinConns=%d databaseMaxConns=%d databaseConnectTimeout=%s address=%q corsOrigins=%v commitMaxRepos=%d commitMaxPages=%d users=%v; want configured values",
			got.DatabaseURL == "postgres://uatu:secret@localhost/uatu",
			got.APIKey == "01234567890123456789012345678901", got.GitHubToken == "test-token",
			got.DatabaseSSLMode, got.DatabaseMinConns, got.DatabaseMaxConns, got.DatabaseConnectTimeout,
			got.Address, got.CORSOrigins, got.CommitMaxRepos, got.CommitMaxPages, got.Users)
	}
}

func TestLoad_deletionOptIn(t *testing.T) {
	for _, value := range []string{"", "false", "true", "1", "yes", "TRUE", " true "} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("UATU_ENABLE_DELETIONS", value)
			cfg, err := Load()
			invalid := value != "" && value != "false" && value != "true"
			if (err != nil) != invalid || cfg.EnableDeletions != (value == "true") {
				t.Fatalf("setting %q: enabled=%t, err=%v", value, cfg.EnableDeletions, err)
			}
		})
	}
}

func TestLoad_defaultsDatabasePool(t *testing.T) {
	t.Setenv("UATU_DATABASE_URL", "postgres://uatu@localhost/uatu")
	t.Setenv("UATU_DB_SSLMODE", "")
	t.Setenv("UATU_DB_MIN_CONNS", "")
	t.Setenv("UATU_DB_MAX_CONNS", "")
	t.Setenv("UATU_DB_CONNECT_TIMEOUT", "")
	t.Setenv("UATU_COMMIT_MAX_REPOS", "")
	t.Setenv("UATU_COMMIT_MAX_PAGES", "")
	t.Setenv("UATU_API_KEY", "")
	t.Setenv("UATU_CORS_ORIGINS", "")

	got, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.DatabaseSSLMode != "verify-full" ||
		got.DatabaseMinConns != 0 ||
		got.DatabaseMaxConns != 10 ||
		got.DatabaseConnectTimeout != 5*time.Second {
		t.Errorf("Load database defaults = SSL mode %q, min conns %d, max conns %d, connect timeout %s; want verify-full, 0, 10, and 5s",
			got.DatabaseSSLMode, got.DatabaseMinConns, got.DatabaseMaxConns, got.DatabaseConnectTimeout)
	}
	if got.CommitMaxRepos != 50 || got.CommitMaxPages != 20 {
		t.Errorf("Load commit limits = %d repos, %d pages, want 50 and 20",
			got.CommitMaxRepos, got.CommitMaxPages)
	}
}

func TestLoad_rejectsInvalidPoolSettings(t *testing.T) {
	tests := []struct {
		name string
		set  func(*testing.T)
	}{
		{
			name: "malformed maximum",
			set: func(t *testing.T) {
				t.Setenv("UATU_DB_MAX_CONNS", "many")
			},
		},
		{
			name: "minimum above maximum",
			set: func(t *testing.T) {
				t.Setenv("UATU_DB_MIN_CONNS", "12")
				t.Setenv("UATU_DB_MAX_CONNS", "10")
			},
		},
		{
			name: "nonpositive timeout",
			set: func(t *testing.T) {
				t.Setenv("UATU_DB_CONNECT_TIMEOUT", "0s")
			},
		},
		{
			name: "invalid ssl mode",
			set: func(t *testing.T) {
				t.Setenv("UATU_DB_SSLMODE", "trust-me")
			},
		},
		{
			name: "short API key",
			set: func(t *testing.T) {
				t.Setenv("UATU_API_KEY", "short")
			},
		},
		{
			name: "API key contains whitespace",
			set: func(t *testing.T) {
				t.Setenv("UATU_API_KEY", "01234567890123456789012345678901 ")
			},
		},
		{
			name: "wildcard CORS origin",
			set: func(t *testing.T) {
				t.Setenv("UATU_CORS_ORIGINS", "*")
			},
		},
		{
			name: "CORS origin includes a path",
			set: func(t *testing.T) {
				t.Setenv("UATU_CORS_ORIGINS", "https://app.example/path")
			},
		},
		{
			name: "CORS origin includes an empty query",
			set: func(t *testing.T) {
				t.Setenv("UATU_CORS_ORIGINS", "https://app.example?")
			},
		},
		{
			name: "duplicate CORS origin",
			set: func(t *testing.T) {
				t.Setenv("UATU_CORS_ORIGINS", "https://app.example,https://app.example")
			},
		},
		{
			name: "zero commit repository limit",
			set: func(t *testing.T) {
				t.Setenv("UATU_COMMIT_MAX_REPOS", "0")
			},
		},
		{
			name: "excessive commit page limit",
			set: func(t *testing.T) {
				t.Setenv("UATU_COMMIT_MAX_PAGES", "1001")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.set(t)
			if _, err := Load(); err == nil {
				t.Fatal("Load() error = nil, want error")
			}
		})
	}
}

func TestLoad_forgeSelection(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "gl")
	t.Setenv("CODEBERG_TOKEN", "cb")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Forges) != 3 || cfg.GitLabToken != "gl" || cfg.CodebergToken != "cb" {
		t.Errorf("defaults = forges %v, GitLab token configured %t, Codeberg token configured %t; want all forges and tokens",
			cfg.Forges, cfg.GitLabToken != "", cfg.CodebergToken != "")
	}
	t.Setenv("UATU_FORGES", "gitlab.com, Codeberg.org")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ForgeEnabled("github.com") || !cfg.ForgeEnabled("gitlab.com") || !cfg.ForgeEnabled("codeberg.org") {
		t.Errorf("forges = %v", cfg.Forges)
	}
	for _, bad := range []string{"git.example.com", "gitlab.com,gitlab.com"} {
		t.Setenv("UATU_FORGES", bad)
		if _, err := Load(); err == nil {
			t.Errorf("UATU_FORGES=%q accepted", bad)
		}
	}
}
