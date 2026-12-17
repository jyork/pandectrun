package engine

import (
	"fmt"
	"regexp"
)

var workflowIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

// ValidateWorkflowID validates the case-sensitive workflow identifier id.
// IDs contain 1 to 128 ASCII characters, start with an alphanumeric character,
// and contain only alphanumeric characters, hyphens and underscores.
// It returns nil for a valid ID or an error wrapping ErrInvalidInput.
func ValidateWorkflowID(id string) error {
	if !workflowIDPattern.MatchString(id) {
		return fmt.Errorf("%w: workflow ID must contain 1 to 128 ASCII alphanumeric, hyphen or underscore characters and start with an alphanumeric character", ErrInvalidInput)
	}
	return nil
}
