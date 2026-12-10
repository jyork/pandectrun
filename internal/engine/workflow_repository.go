package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"
)

// WorkflowDefinitionRepository manages the persistence and retrieval
// of immutable, versioned workflow definitions. Callers assign versions.
// Create rejects duplicate identities; reads return independent definitions.
// ListWorkflows returns the latest version per ID, ordered by ID.
// ListWorkflowVersions returns all versions for an ID in ascending order;
// an unknown ID returns an empty list. Individual missing reads return ErrNotFound.
type WorkflowDefinitionRepository interface {
	CreateWorkflow(ctx context.Context, def WorkflowDefinition) error
	GetWorkflow(ctx context.Context, id string, version int) (WorkflowDefinition, error)
	GetLatestWorkflow(ctx context.Context, id string) (WorkflowDefinition, error)
	ListWorkflows(ctx context.Context) ([]WorkflowDefinition, error)
	ListWorkflowVersions(ctx context.Context, id string) ([]WorkflowDefinition, error)
}

// ValidateStoredWorkflow checks structural and portable persistence constraints.
// Parameters:
//   - def: candidate immutable workflow version.
//
// Returns:
//   - error: ErrInvalidInput wrapped with a validation reason, or nil.
func ValidateStoredWorkflow(def WorkflowDefinition) error {
	if err := ValidateWorkflow(def); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	validText := func(s string) bool {
		return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
	}
	if def.Version > math.MaxInt32 || !validText(def.ID) || !validText(def.Name) {
		return fmt.Errorf("%w: invalid workflow identity or name", ErrInvalidInput)
	}
	for _, step := range def.Steps {
		if !validText(step.ID) || !validText(step.Type) ||
			step.Retry.MaxAttempts > math.MaxInt32 || step.Retry.BaseDelay < 0 ||
			step.Retry.MaxDelay < 0 || (step.Retry.MaxDelay > 0 && step.Retry.BaseDelay > step.Retry.MaxDelay) {
			return fmt.Errorf("%w: invalid step fields or retry policy", ErrInvalidInput)
		}
		if step.Config != nil && (!json.Valid(step.Config) || !utf8.Valid(step.Config)) {
			return fmt.Errorf("%w: invalid step configuration JSON", ErrInvalidInput)
		}
		seen := make(map[string]bool)
		for _, dependency := range step.DependsOn {
			if seen[dependency] {
				return fmt.Errorf("%w: duplicate dependency", ErrInvalidInput)
			}
			seen[dependency] = true
		}
	}
	return nil
}
