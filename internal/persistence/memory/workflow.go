package memory

import (
	"context"
	"slices"
	"sort"
	"sync"

	"github.com/jyork/pandectrun/internal/engine"
)

// WorkflowDefinitionRepository stores immutable workflow versions in memory.
type WorkflowDefinitionRepository struct {
	mu          sync.RWMutex
	definitions map[string]map[int]engine.WorkflowDefinition
}

var _ engine.WorkflowDefinitionRepository = (*WorkflowDefinitionRepository)(nil)

// NewWorkflowDefinitionRepository returns an empty workflow repository.
func NewWorkflowDefinitionRepository() *WorkflowDefinitionRepository {
	return &WorkflowDefinitionRepository{definitions: make(map[string]map[int]engine.WorkflowDefinition)}
}

// cloneWorkflow detaches all mutable slices from the stored definition.
func cloneWorkflow(def engine.WorkflowDefinition) engine.WorkflowDefinition {
	def.Steps = slices.Clone(def.Steps)
	for i := range def.Steps {
		def.Steps[i].DependsOn = slices.Clone(def.Steps[i].DependsOn)
		def.Steps[i].Config = slices.Clone(def.Steps[i].Config)
	}
	return def
}

// CreateWorkflow stores def or returns a validation or duplicate error.
// ctx controls cancellation before the operation; def supplies the version.
func (r *WorkflowDefinitionRepository) CreateWorkflow(ctx context.Context, def engine.WorkflowDefinition) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := engine.ValidateStoredWorkflow(def); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.definitions[def.ID] == nil {
		r.definitions[def.ID] = make(map[int]engine.WorkflowDefinition)
	}
	if _, exists := r.definitions[def.ID][def.Version]; exists {
		return engine.ErrAlreadyExists
	}
	r.definitions[def.ID][def.Version] = cloneWorkflow(def)
	return nil
}

// GetWorkflow returns a detached definition for id and version, or ErrNotFound.
// ctx controls cancellation before the read.
func (r *WorkflowDefinitionRepository) GetWorkflow(ctx context.Context, id string, version int) (engine.WorkflowDefinition, error) {
	if err := ctx.Err(); err != nil {
		return engine.WorkflowDefinition{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	def, exists := r.definitions[id][version]
	if !exists {
		return engine.WorkflowDefinition{}, engine.ErrNotFound
	}
	return cloneWorkflow(def), nil
}

// latest selects the highest version while the caller holds the read lock.
func latest(versions map[int]engine.WorkflowDefinition) engine.WorkflowDefinition {
	var def engine.WorkflowDefinition
	for version, candidate := range versions {
		if version > def.Version {
			def = candidate
		}
	}
	return cloneWorkflow(def)
}

// GetLatestWorkflow returns the highest stored version for id, or ErrNotFound.
// ctx controls cancellation before the read.
func (r *WorkflowDefinitionRepository) GetLatestWorkflow(ctx context.Context, id string) (engine.WorkflowDefinition, error) {
	if err := ctx.Err(); err != nil {
		return engine.WorkflowDefinition{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	def := latest(r.definitions[id])
	if def.Version == 0 {
		return def, engine.ErrNotFound
	}
	return def, nil
}

// ListWorkflows returns the latest detached definition per ID, sorted by ID.
// ctx controls cancellation before the read.
func (r *WorkflowDefinitionRepository) ListWorkflows(ctx context.Context) ([]engine.WorkflowDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	defs := make([]engine.WorkflowDefinition, 0, len(r.definitions))
	for _, versions := range r.definitions {
		defs = append(defs, latest(versions))
	}
	sort.Slice(defs, func(i, j int) bool {
		return defs[i].ID < defs[j].ID
	})
	return defs, nil
}

// ListWorkflowVersions returns detached versions for id in ascending order.
// ctx controls cancellation before the read; unknown IDs return an empty slice.
func (r *WorkflowDefinitionRepository) ListWorkflowVersions(ctx context.Context, id string) ([]engine.WorkflowDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	defs := make([]engine.WorkflowDefinition, 0, len(r.definitions[id]))
	for _, def := range r.definitions[id] {
		defs = append(defs, cloneWorkflow(def))
	}
	sort.Slice(defs, func(i, j int) bool {
		return defs[i].Version < defs[j].Version
	})
	return defs, nil
}
