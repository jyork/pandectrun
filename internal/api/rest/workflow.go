package rest

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"

	"github.com/jyork/pandectrun/internal/engine"
)

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json.")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, a.maxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var def engine.WorkflowDefinition
	if err := decoder.Decode(&def); err != nil {
		decodeError(w, err)
		return
	}
	// Reject trailing JSON values and enforce the limit across the entire body.
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		decodeError(w, err)
		return
	}
	if err := engine.ValidateWorkflowID(def.ID); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "invalid_workflow", "Workflow ID must contain 1 to 128 ASCII letters, digits, hyphens or underscores and start with a letter or digit.")
		return
	}
	if err := a.workflows.Create(r.Context(), def); err != nil {
		repositoryError(w, err)
		return
	}
	w.Header().Set("Location", "/api/v1/workflows/"+url.PathEscape(def.ID)+"/versions/"+strconv.Itoa(def.Version))
	writeJSON(w, http.StatusCreated, def)
}

func decodeError(w http.ResponseWriter, err error) {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) {
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "Request body exceeds the configured limit.")
		return
	}
	writeError(w, http.StatusBadRequest, "invalid_json", "Expected one valid JSON workflow definition.")
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	defs, err := a.workflows.List(r.Context())
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, defs)
}

func (a *API) latest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := engine.ValidateWorkflowID(id); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_workflow_id", "Invalid workflow ID.")
		return
	}
	def, err := a.workflows.Latest(r.Context(), id)
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, def)
}

func (a *API) versions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := engine.ValidateWorkflowID(id); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_workflow_id", "Invalid workflow ID.")
		return
	}
	defs, err := a.workflows.Versions(r.Context(), id)
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, defs)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := engine.ValidateWorkflowID(id); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_workflow_id", "Invalid workflow ID.")
		return
	}
	version, err := strconv.ParseInt(r.PathValue("version"), 10, 32)
	if err != nil || version <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_version", "Version must be a positive 32-bit integer.")
		return
	}
	def, err := a.workflows.Get(r.Context(), id, int(version))
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, def)
}
