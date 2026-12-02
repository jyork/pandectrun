// Package config loads and validates application startup configuration.
package config

import (
	"errors"
	"os"
	"strings"
	"time"
)

// RepositoryBackend identifies a supported execution persistence adapter.
type RepositoryBackend string

const (
	RepositoryMemory   RepositoryBackend = "memory"
	RepositoryPostgres RepositoryBackend = "postgres"
)

// Config contains application startup settings. PostgresDSN must not contain
// credentials. PostgresPasswordFile identifies an optional mounted secret.
type Config struct {
	Repository           RepositoryBackend
	PostgresDSN          string
	PostgresPasswordFile string
	StartupTimeout       time.Duration
}

// Load reads application configuration from environment variables.
//
// Returns:
//   - Config: validated startup settings, defaulting to memory and 10 seconds.
//   - error: an invalid configuration error, without credential values.
func Load() (Config, error) {
	return load(os.LookupEnv)
}

// load accepts an environment lookup function so tests need no process-wide changes.
func load(lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{Repository: RepositoryMemory, StartupTimeout: 10 * time.Second}
	if value, ok := lookup("PANDECTRUN_REPOSITORY"); ok {
		cfg.Repository = RepositoryBackend(strings.TrimSpace(value))
	}
	cfg.PostgresDSN, _ = lookup("PANDECTRUN_POSTGRES_DSN")
	cfg.PostgresPasswordFile, _ = lookup("PANDECTRUN_POSTGRES_PASSWORD_FILE")
	if value, ok := lookup("PANDECTRUN_STARTUP_TIMEOUT"); ok {
		timeout, err := time.ParseDuration(value)
		if err != nil {
			return Config{}, errors.New("PANDECTRUN_STARTUP_TIMEOUT must be a positive duration")
		}
		cfg.StartupTimeout = timeout
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks backend selection and required startup settings.
//
// Returns:
//   - error: nil for valid settings, otherwise a configuration error.
func (c Config) Validate() error {
	if c.StartupTimeout <= 0 {
		return errors.New("PANDECTRUN_STARTUP_TIMEOUT must be a positive duration")
	}
	switch c.Repository {
	case RepositoryMemory:
		return nil
	case RepositoryPostgres:
		if strings.TrimSpace(c.PostgresDSN) == "" {
			return errors.New("PANDECTRUN_POSTGRES_DSN is required for postgres")
		}
		return nil
	default:
		return errors.New("PANDECTRUN_REPOSITORY must be memory or postgres")
	}
}
