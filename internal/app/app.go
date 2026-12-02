// Package app composes application dependencies and owns their lifecycle.
package app

import (
	"context"
	"sync"

	"github.com/jyork/pandectrun/internal/config"
	"github.com/jyork/pandectrun/internal/engine"
	"github.com/jyork/pandectrun/internal/persistence/memory"
	"github.com/jyork/pandectrun/internal/persistence/postgres"
)

// Application holds the selected execution repository, step registry and
// scheduler. The application coordinates cleanup without managing adapter resources.
type Application struct {
	Repository engine.ExecutionRepository
	Workflows  engine.WorkflowDefinitionRepository
	Registry   *engine.Registry
	Scheduler  *engine.Scheduler

	cleanup   func()
	closeOnce sync.Once
}

// New validates cfg, initializes the selected repository, and constructs the
// scheduler. PostgreSQL startup checks connectivity but does not run migrations.
//
// Parameters:
//   - ctx: parent context for startup operations.
//   - cfg: application configuration.
//
// Returns:
//   - *Application: initialized dependencies owned by the caller.
//   - error: configuration or startup failure; no credentials are included.
func New(ctx context.Context, cfg config.Config) (*Application, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.StartupTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	a := &Application{Registry: engine.NewRegistry()}
	switch cfg.Repository {
	case config.RepositoryMemory:
		a.Repository = memory.NewExecutionRepository()
		a.Workflows = memory.NewWorkflowDefinitionRepository()
	case config.RepositoryPostgres:
		repository, err := postgres.Open(ctx, cfg.PostgresDSN, cfg.PostgresPasswordFile)
		if err != nil {
			return nil, err
		}
		a.Repository = repository
		a.Workflows = repository.WorkflowDefinitions()
		a.cleanup = repository.Close
	}
	a.Scheduler = engine.NewScheduler(a.Registry, a.Repository)
	return a, nil
}

// Close releases application-owned resources. Repeated calls are safe.
// Callers must finish outstanding repository operations before closing.
func (a *Application) Close() {
	a.closeOnce.Do(func() {
		if a.cleanup != nil {
			a.cleanup()
		}
	})
}
