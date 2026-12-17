package app

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jyork/pandectrun/internal/config"
	"github.com/jyork/pandectrun/internal/engine"
	"github.com/jyork/pandectrun/internal/persistence/memory"
	"github.com/jyork/pandectrun/internal/persistence/postgres"
)

// TestMemoryApplication verifies repository selection, scheduler wiring,
// and repeated cleanup without a database connection.
func TestMemoryApplication(t *testing.T) {
	a, err := New(context.Background(), config.Config{Repository: config.RepositoryMemory, StartupTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	if _, ok := a.Repository.(*memory.ExecutionRepository); !ok || a.Workflows == nil || a.Registry == nil || a.Scheduler == nil || a.Executions == nil || a.cleanup != nil {
		t.Fatal("unexpected memory application dependencies")
	}
	id, err := a.Repository.CreateExecution(context.Background(), engine.NewExecution{WorkflowID: "test", WorkflowVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Repository.GetExecution(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	a.Close()
	a.Close()
}

// TestInvalidApplication verifies startup rejects invalid configuration,
// malformed PostgreSQL DSNs, and already-cancelled startup contexts.
func TestInvalidApplication(t *testing.T) {
	for _, cfg := range []config.Config{
		{Repository: "unknown", StartupTimeout: time.Second},
		{Repository: config.RepositoryPostgres, StartupTimeout: time.Second},
		{Repository: config.RepositoryPostgres, PostgresDSN: "postgres://user:secret@localhost:bad/db", StartupTimeout: time.Second},
	} {
		a, err := New(context.Background(), cfg)
		if a != nil {
			a.Close()
		}
		if a != nil || err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("expected sanitized startup failure")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a, err := New(ctx, config.Config{Repository: config.RepositoryMemory, StartupTimeout: time.Second})
	if a != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("expected cancelled startup")
	}
}

// TestPostgresApplication verifies actual database connectivity, adapter
// selection and delegated repository cleanup. It does not mutate the database.
func TestPostgresApplication(t *testing.T) {
	dsn := os.Getenv("PANDECTRUN_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("PANDECTRUN_POSTGRES_TEST_DSN is not configured")
	}
	a, err := New(context.Background(), config.Config{Repository: config.RepositoryPostgres, PostgresDSN: dsn, PostgresPasswordFile: os.Getenv("PANDECTRUN_POSTGRES_TEST_PASSWORD_FILE"), StartupTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	if _, ok := a.Repository.(*postgres.ExecutionRepository); !ok || a.Workflows == nil || a.Registry == nil || a.Scheduler == nil || a.Executions == nil || a.cleanup == nil {
		t.Fatal("unexpected PostgreSQL application dependencies")
	}
	a.Close()
	a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := a.Repository.ListExecutions(ctx, engine.ExecutionQuery{}); err == nil {
		t.Fatal("repository remained usable after application cleanup")
	}
}
