package rest

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/jyork/pandectrun/internal/engine"
)

// validID restricts HTTP-addressable IDs to nonempty single path segments.
func validID(id string) bool {
	return id != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\\x00")
}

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
	if !validID(def.ID) {
		writeError(w, http.StatusUnprocessableEntity, "invalid_workflow", "Workflow ID must be a single path segment.")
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
	def, err := a.workflows.Latest(r.Context(), r.PathValue("id"))
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, def)
}

func (a *API) versions(w http.ResponseWriter, r *http.Request) {
	defs, err := a.workflows.Versions(r.Context(), r.PathValue("id"))
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, defs)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	version, err := strconv.ParseInt(r.PathValue("version"), 10, 32)
	if err != nil || version <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_version", "Version must be a positive 32-bit integer.")
		return
	}
	def, err := a.workflows.Get(r.Context(), r.PathValue("id"), int(version))
	if err != nil {
		repositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, def)
}
