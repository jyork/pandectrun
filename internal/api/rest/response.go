package rest

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/jyork/pandectrun/internal/engine"
)

// writeJSON serializes a response before committing its HTTP status.
func writeJSON(w http.ResponseWriter, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		status = http.StatusInternalServerError
		data = []byte(`{"error":{"code":"internal_error","message":"Internal server error."}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(append(data, '\n'))
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

// repositoryError maps domain errors without exposing internal error details.
func repositoryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, engine.ErrNotFound):
		writeError(w, http.StatusNotFound, "workflow_not_found", "Workflow definition not found.")
	case errors.Is(err, engine.ErrAlreadyExists):
		writeError(w, http.StatusConflict, "workflow_already_exists", "The specified workflow version already exists.")
	case errors.Is(err, engine.ErrInvalidInput):
		writeError(w, http.StatusUnprocessableEntity, "invalid_workflow", "Invalid workflow definition.")
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", "Internal server error.")
	}
}
