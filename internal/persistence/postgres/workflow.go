package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jyork/pandectrun/internal/engine"
)

// WorkflowDefinitionRepository persists immutable workflow definitions using a borrowed pool.
type WorkflowDefinitionRepository struct {
	pool *pgxpool.Pool
}

var _ engine.WorkflowDefinitionRepository = (*WorkflowDefinitionRepository)(nil)

// WorkflowDefinitions returns a workflow repository borrowing r's pool.
// The caller must keep r open for the lifetime of the returned repository.
func (r *ExecutionRepository) WorkflowDefinitions() *WorkflowDefinitionRepository {
	return &WorkflowDefinitionRepository{pool: r.pool}
}

// CreateWorkflow atomically inserts def and its steps and dependencies.
// ctx controls the transaction; errors include invalid input and duplicate version.
func (r *WorkflowDefinitionRepository) CreateWorkflow(ctx context.Context, def engine.WorkflowDefinition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := engine.ValidateStoredWorkflow(def); err != nil {
		return err
	}
	return pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO workflow_definitions (workflow_id, version, name)
			VALUES ($1,$2,$3) ON CONFLICT (workflow_id, version) DO NOTHING`, def.ID, def.Version, def.Name)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return engine.ErrAlreadyExists
		}
		// Insert all step definitions before dependencies so forward references are valid.
		for position, step := range def.Steps {
			_, err := tx.Exec(ctx, `INSERT INTO step_definitions
				(workflow_id, workflow_version, step_id, step_type, position, config, max_attempts, base_delay_ns, max_delay_ns)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, def.ID, def.Version, step.ID, step.Type,
				position, step.Config, int32(step.Retry.MaxAttempts), int64(step.Retry.BaseDelay), int64(step.Retry.MaxDelay))
			if err != nil {
				return err
			}
		}
		for _, step := range def.Steps {
			for position, dependency := range step.DependsOn {
				_, err := tx.Exec(ctx, `INSERT INTO step_dependencies
					(workflow_id, workflow_version, step_id, depends_on_step_id, position)
					VALUES ($1,$2,$3,$4,$5)`, def.ID, def.Version, step.ID, dependency, position)
				if err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// GetWorkflow returns the immutable definition for id and version or ErrNotFound.
// ctx controls database reads.
func (r *WorkflowDefinitionRepository) GetWorkflow(ctx context.Context, id string, version int) (engine.WorkflowDefinition, error) {
	if version <= 0 || version > math.MaxInt32 {
		return engine.WorkflowDefinition{}, engine.ErrNotFound
	}
	return r.getOne(ctx, `SELECT workflow_id, version, name FROM workflow_definitions
		WHERE workflow_id=$1 AND version=$2`, id, version)
}

// GetLatestWorkflow returns the highest version for id or ErrNotFound.
// ctx controls database reads.
func (r *WorkflowDefinitionRepository) GetLatestWorkflow(ctx context.Context, id string) (engine.WorkflowDefinition, error) {
	return r.getOne(ctx, `SELECT workflow_id, version, name FROM workflow_definitions
		WHERE workflow_id=$1 ORDER BY version DESC LIMIT 1`, id)
}

// getOne reconstructs a single definition from a consistent read snapshot.
func (r *WorkflowDefinitionRepository) getOne(ctx context.Context, query string, args ...any) (engine.WorkflowDefinition, error) {
	defs, err := r.read(ctx, query, args...)
	if err != nil {
		return engine.WorkflowDefinition{}, err
	}
	if len(defs) == 0 {
		return engine.WorkflowDefinition{}, engine.ErrNotFound
	}
	return defs[0], nil
}

// ListWorkflows returns the latest version per workflow ID, ordered by ID.
// ctx controls database reads.
func (r *WorkflowDefinitionRepository) ListWorkflows(ctx context.Context) ([]engine.WorkflowDefinition, error) {
	return r.read(ctx, `SELECT DISTINCT ON (workflow_id COLLATE "C") workflow_id, version, name
		FROM workflow_definitions ORDER BY workflow_id COLLATE "C", version DESC`)
}

// ListWorkflowVersions returns all versions for id in ascending order.
// ctx controls database reads; unknown IDs return an empty slice.
func (r *WorkflowDefinitionRepository) ListWorkflowVersions(ctx context.Context, id string) ([]engine.WorkflowDefinition, error) {
	return r.read(ctx, `SELECT workflow_id, version, name FROM workflow_definitions
		WHERE workflow_id=$1 ORDER BY version`, id)
}

// read loads headers and their children in one repeatable-read transaction.
// Close each result set before issuing another query on the same connection.
func (r *WorkflowDefinitionRepository) read(ctx context.Context, query string, args ...any) ([]engine.WorkflowDefinition, error) {
	defs := make([]engine.WorkflowDefinition, 0)
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defs, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (engine.WorkflowDefinition, error) {
			var def engine.WorkflowDefinition
			err := row.Scan(&def.ID, &def.Version, &def.Name)
			return def, err
		})
		if err != nil {
			return err
		}
		for i := range defs {
			if err := loadWorkflowSteps(ctx, tx, &defs[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read workflow definitions: %w", err)
	}
	return defs, nil
}

// loadWorkflowSteps reconstructs ordered step definitions and dependencies from normalized rows.
func loadWorkflowSteps(ctx context.Context, tx pgx.Tx, def *engine.WorkflowDefinition) error {
	rows, err := tx.Query(ctx, `SELECT step_id, step_type, config::text, max_attempts, base_delay_ns, max_delay_ns
		FROM step_definitions WHERE workflow_id=$1 AND workflow_version=$2 ORDER BY position`, def.ID, def.Version)
	if err != nil {
		return err
	}
	def.Steps, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (engine.StepDefinition, error) {
		var step engine.StepDefinition
		var config *string
		var attempts int32
		var base, max int64
		err := row.Scan(&step.ID, &step.Type, &config, &attempts, &base, &max)
		if config != nil {
			step.Config = json.RawMessage(*config)
		}
		step.Retry = engine.RetryPolicy{MaxAttempts: uint(attempts), BaseDelay: time.Duration(base), MaxDelay: time.Duration(max)}
		return step, err
	})
	if err != nil {
		return err
	}
	index := make(map[string]int, len(def.Steps))
	for i, step := range def.Steps {
		index[step.ID] = i
	}
	rows, err = tx.Query(ctx, `SELECT step_id, depends_on_step_id FROM step_dependencies
		WHERE workflow_id=$1 AND workflow_version=$2 ORDER BY step_id, position`, def.ID, def.Version)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, dependency string
		if err := rows.Scan(&id, &dependency); err != nil {
			return err
		}
		i, ok := index[id]
		if !ok {
			return errors.New("workflow dependency references missing step")
		}
		def.Steps[i].DependsOn = append(def.Steps[i].DependsOn, dependency)
	}
	return rows.Err()
}
