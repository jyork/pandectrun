// Package app composes application dependencies and owns their lifecycle.
package app

import (
	"context"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jyork/pandectrun/internal/config"
	"github.com/jyork/pandectrun/internal/engine"
	"github.com/jyork/pandectrun/internal/persistence/memory"
	"github.com/jyork/pandectrun/internal/persistence/postgres"
)

// Application holds the selected execution repository, step registry and
// scheduler. The application owns any database connection pool.
type Application struct {
	Repository engine.ExecutionRepository
	Registry *engine.Registry
	Scheduler *engine.Scheduler
	pool *pgxpool.Pool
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
	case config.RepositoryPostgres:
		poolConfig, err := pgxpool.ParseConfig(cfg.PostgresDSN)
		if err != nil {
			return nil, errors.New("invalid PostgreSQL connection configuration")
		}
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			return nil, errors.New("could not initialize PostgreSQL connection pool")
		}
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, errors.New("could not connect to PostgreSQL")
		}
		a.pool = pool
		a.Repository = postgres.NewExecutionRepository(pool)
	}
	a.Scheduler = engine.NewScheduler(a.Registry, a.Repository)
	return a, nil
}

// Close releases application-owned resources. Repeated calls are safe.
// Callers must finish outstanding repository operations before closing.
func (a *Application) Close() {
	a.closeOnce.Do(func() {
		if a.pool != nil {
			a.pool.Close()
		}
	})
}
