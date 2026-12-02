package memory

import (
	"testing"

	"github.com/jyork/pandectrun/internal/engine"
	"github.com/jyork/pandectrun/internal/persistence/repositorytest"
)

// TestWorkflowRepository runs the shared immutable definition contract in memory.
func TestWorkflowRepository(t *testing.T) {
	repositorytest.RunWorkflow(t, func(t *testing.T) engine.WorkflowDefinitionRepository {
		return NewWorkflowDefinitionRepository()
	})
}
