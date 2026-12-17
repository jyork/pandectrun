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

// HealthChecker checks the availability of an application dependency.
type HealthChecker interface {
	Ping(ctx context.Context) error
}

// Application holds the selected repositories, step registry, scheduler,
// and execution service. The application coordinates cleanup without
// managing adapter resources.
type Application struct {
	Repository engine.ExecutionRepository
	Workflows  engine.WorkflowDefinitionRepository
	Registry   *engine.Registry
	Scheduler  *engine.Scheduler
	Executions *ExecutionService

	health    HealthChecker
	cleanup   func()
	closeOnce sync.Once
}

// New validates cfg, initializes the selected repository, and constructs the
// scheduler and execution service. PostgreSQL startup checks connectivity but
// does not run migrations.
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
		repository := memory.NewExecutionRepository()
		a.Repository = repository
		a.health = repository
		a.Workflows = memory.NewWorkflowDefinitionRepository()
	case config.RepositoryPostgres:
		repository, err := postgres.Open(ctx, cfg.PostgresDSN, cfg.PostgresPasswordFile)
		if err != nil {
			return nil, err
		}
		a.Repository = repository
		a.health = repository
		a.Workflows = repository.WorkflowDefinitions()
		a.cleanup = repository.Close
	}
	a.Scheduler = engine.NewScheduler(a.Registry, a.Repository)
	a.Executions = NewExecutionService(a.Workflows, a.Repository, a.Scheduler)
	return a, nil
}

// Close releases application-owned resources. Repeated calls are safe.
// Callers must drain Executions and finish other repository operations before closing.
func (a *Application) Close() {
	a.closeOnce.Do(func() {
		if a.cleanup != nil {
			a.cleanup()
		}
	})
}

// Ready checks the selected persistence adapter using ctx for cancellation
// and returns nil when it is available, or an error otherwise.
func (a *Application) Ready(ctx context.Context) error {
	return a.health.Ping(ctx)
}
