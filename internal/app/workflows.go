package app

import (
	"context"

	"github.com/jyork/pandectrun/internal/engine"
)

// WorkflowService coordinates workflow definition use cases independently of HTTP.
type WorkflowService struct {
	repository engine.WorkflowDefinitionRepository
}

// NewWorkflowService returns a service using the supplied definition repository.
func NewWorkflowService(repository engine.WorkflowDefinitionRepository) *WorkflowService {
	return &WorkflowService{repository: repository}
}

// Create stores the supplied immutable definition or returns a repository error.
func (s *WorkflowService) Create(ctx context.Context, def engine.WorkflowDefinition) error {
	return s.repository.CreateWorkflow(ctx, def)
}

// Get returns the requested version or a repository error.
func (s *WorkflowService) Get(ctx context.Context, id string, version int) (engine.WorkflowDefinition, error) {
	return s.repository.GetWorkflow(ctx, id, version)
}

// Latest returns the highest version for id or a repository error.
func (s *WorkflowService) Latest(ctx context.Context, id string) (engine.WorkflowDefinition, error) {
	return s.repository.GetLatestWorkflow(ctx, id)
}

// List returns the latest definitions or a repository error.
func (s *WorkflowService) List(ctx context.Context) ([]engine.WorkflowDefinition, error) {
	return s.repository.ListWorkflows(ctx)
}

// Versions returns all versions for id or a repository error.
func (s *WorkflowService) Versions(ctx context.Context, id string) ([]engine.WorkflowDefinition, error) {
	return s.repository.ListWorkflowVersions(ctx, id)
}
