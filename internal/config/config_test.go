package config

import (
	"strings"
	"testing"
	"time"
)

// TestLoad verifies defaults, explicit backend selection, required settings,
// duration parsing, and rejection of unsupported configuration.
func TestLoad(t *testing.T) {
	tests := []struct {
		name      string
		env       map[string]string
		backend   RepositoryBackend
		timeout   time.Duration
		wantError bool
	}{
		{name: "defaults", backend: RepositoryMemory, timeout: 10 * time.Second},
		{name: "memory", env: map[string]string{"PANDECTRUN_REPOSITORY": "memory"}, backend: RepositoryMemory, timeout: 10 * time.Second},
		{name: "postgres", env: map[string]string{"PANDECTRUN_REPOSITORY": "postgres", "PANDECTRUN_POSTGRES_DSN": "postgres://user@localhost/db?sslmode=disable", "PANDECTRUN_POSTGRES_PASSWORD_FILE": "/run/secrets/password", "PANDECTRUN_STARTUP_TIMEOUT": "2s"}, backend: RepositoryPostgres, timeout: 2 * time.Second},
		{name: "missing DSN", env: map[string]string{"PANDECTRUN_REPOSITORY": "postgres"}, wantError: true},
		{name: "unknown backend", env: map[string]string{"PANDECTRUN_REPOSITORY": "other"}, wantError: true},
		{name: "empty backend", env: map[string]string{"PANDECTRUN_REPOSITORY": ""}, wantError: true},
		{name: "invalid timeout", env: map[string]string{"PANDECTRUN_STARTUP_TIMEOUT": "secret"}, wantError: true},
		{name: "zero timeout", env: map[string]string{"PANDECTRUN_STARTUP_TIMEOUT": "0s"}, wantError: true},
		{name: "negative timeout", env: map[string]string{"PANDECTRUN_STARTUP_TIMEOUT": "-1s"}, wantError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := load(func(key string) (string, bool) {
				value, ok := tc.env[key]
				return value, ok
			})
			if tc.wantError {
				if err == nil || strings.Contains(err.Error(), "secret") {
					t.Fatalf("expected sanitized configuration error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Repository != tc.backend || cfg.StartupTimeout != tc.timeout ||
				cfg.PostgresDSN != tc.env["PANDECTRUN_POSTGRES_DSN"] ||
				cfg.PostgresPasswordFile != tc.env["PANDECTRUN_POSTGRES_PASSWORD_FILE"] {
				t.Fatal("unexpected configuration")
			}
		})
	}
}
