package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/jyork/pandectrun/internal/engine"
	"github.com/jyork/pandectrun/internal/persistence/repositorytest"
)

// TestWorkflowRepository runs the shared contract against an isolated schema.
func TestWorkflowRepository(t *testing.T) {
	repositorytest.RunWorkflow(t, func(t *testing.T) engine.WorkflowDefinitionRepository {
		return migratedRepository(t).WorkflowDefinitions()
	})
}

// TestWorkflowRollback forces an edge insert to fail and verifies that the
// header and nodes are rolled back with the failed dependency.
func TestWorkflowRollback(t *testing.T) {
	r := migratedRepository(t)
	ctx := context.Background()
	_, err := r.pool.Exec(ctx, "ALTER TABLE step_dependencies ADD CHECK (depends_on_step_id <> 'a')")
	requireSuccess(t, err)
	def := engine.WorkflowDefinition{ID: "rollback", Version: 1, Steps: []engine.StepDefinition{
		{ID: "a", Type: "test"},
		{ID: "b", Type: "test", DependsOn: []string{"a"}},
	}}
	w := r.WorkflowDefinitions()
	if err := w.CreateWorkflow(ctx, def); err == nil {
		t.Fatal("expected dependency insert failure")
	}
	if _, err := w.GetLatestWorkflow(ctx, def.ID); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal("failed transaction left a workflow definition")
	}
}
