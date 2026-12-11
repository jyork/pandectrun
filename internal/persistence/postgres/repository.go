// Package postgres implements PostgreSQL-backed execution persistence.
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jyork/pandectrun/internal/engine"
)

// ExecutionRepository holds the connection pool used for execution persistence.
// Repositories opened with Open own their pool; repositories constructed with
// NewExecutionRepository borrow a caller-owned pool.
type ExecutionRepository struct {
	pool     *pgxpool.Pool
	ownsPool bool
}

// Verify at compile time that the PostgreSQL repository implements the engine interface.
var _ engine.ExecutionRepository = (*ExecutionRepository)(nil)

// NewExecutionRepository constructs a PostgreSQL repository.
//
// Parameters:
//   - pool: an initialized, caller-owned connection pool.
//
// Returns:
//   - *ExecutionRepository: the repository using pool.
func NewExecutionRepository(pool *pgxpool.Pool) *ExecutionRepository {
	return &ExecutionRepository{pool: pool}
}

// Open creates an owned connection pool and verifies database connectivity.
// It does not apply migrations or verify schema readiness.
//
// Parameters:
//   - ctx: context controlling connection initialization and connectivity checks.
//   - dsn: password-free PostgreSQL connection URL.
//   - passwordFile: optional path to a mounted password secret.
//
// Returns:
//   - *ExecutionRepository: a repository whose pool is released by Close.
//   - error: a sanitized startup error or context cancellation error.
func Open(ctx context.Context, dsn, passwordFile string) (*ExecutionRepository, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	config, err := parsePoolConfig(dsn, passwordFile)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("could not initialize PostgreSQL connection pool")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("could not connect to PostgreSQL")
	}
	return &ExecutionRepository{pool: pool, ownsPool: true}, nil
}

// Close releases the connection pool if this repository owns it.
// Repeated calls are safe. Borrowed pools are not closed; their caller
// remains responsible for cleanup. Finish outstanding operations first.
func (r *ExecutionRepository) Close() {
	if r.ownsPool {
		r.pool.Close()
	}
}

// Ping checks pool and database connectivity using ctx for cancellation.
// It returns nil on success or an error if connectivity cannot be verified.
func (r *ExecutionRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}
