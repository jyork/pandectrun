package engine

import (
	"errors"
	"strings"
	"testing"
)

// TestValidateWorkflowID covers allowed characters, length boundaries and
// rejected path, whitespace, control and non-ASCII characters.
func TestValidateWorkflowID(t *testing.T) {
	for _, tc := range []struct {
		id    string
		valid bool
	}{
		{"a", true}, {"123", true}, {"Workflow_1-v2", true},
		{strings.Repeat("a", 128), true},
		{"", false}, {strings.Repeat("a", 129), false},
		{"-a", false}, {"_a", false}, {".", false}, {"..", false},
		{"a.b", false}, {"a/b", false}, {"a\\b", false},
		{"a b", false}, {"a\t", false}, {"a\n", false}, {"a\x00", false},
		{"a%20b", false}, {"a?b", false}, {"a#b", false}, {"café", false},
	} {
		err := ValidateWorkflowID(tc.id)
		if tc.valid && err != nil || !tc.valid && !errors.Is(err, ErrInvalidInput) {
			t.Errorf("ValidateWorkflowID(%q) = %v, valid=%t", tc.id, err, tc.valid)
		}
	}
}

// TestWorkflowIDValidation verifies that structural and persistence validation
// both enforce the domain identifier contract.
func TestWorkflowIDValidation(t *testing.T) {
	def := WorkflowDefinition{ID: "invalid/id", Version: 1, Steps: []StepDefinition{{ID: "a", Type: "test"}}}
	if !errors.Is(ValidateWorkflow(def), ErrInvalidInput) {
		t.Fatal("structural validation accepted invalid ID")
	}
	if !errors.Is(ValidateStoredWorkflow(def), ErrInvalidInput) {
		t.Fatal("persistence validation accepted invalid ID")
	}
}
