// Package rest implements the versioned HTTP transport for PandectRun.
package rest

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/jyork/pandectrun/internal/app"
)

// API holds transport dependencies and the service readiness state.
type API struct {
	workflows    *app.WorkflowService
	checkReady func(context.Context) error
	maxBodyBytes int64
	ready        atomic.Bool
}

// New returns an HTTP API using workflows, a positive request body limit, and a readiness callback.
func New(workflows *app.WorkflowService, maxBodyBytes int64, checkReady func(context.Context) error) *API {
	a := &API{workflows: workflows, maxBodyBytes: maxBodyBytes, checkReady: checkReady}
	a.ready.Store(true)
	return a
}

// SetReady controls readiness during startup and shutdown.
func (a *API) SetReady(ready bool) {
	a.ready.Store(ready)
}

// Handler returns the versioned routes and JSON fallback handlers.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	a.route(mux, "/health/live", "GET", a.live)
	a.route(mux, "/health/ready", "GET", a.readiness)
	a.route(mux, "/api/v1/workflows", "GET, POST", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			a.create(w, r)
			return
		}
		a.list(w, r)
	})
	a.route(mux, "/api/v1/workflows/{id}", "GET", a.latest)
	a.route(mux, "/api/v1/workflows/{id}/versions", "GET", a.versions)
	a.route(mux, "/api/v1/workflows/{id}/versions/{version}", "GET", a.get)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "Endpoint not found.")
	})
	return mux
}

// route enforces supported methods with a consistent JSON error response.
func (a *API) route(mux *http.ServeMux, path, allow string, handler http.HandlerFunc) {
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && !(allow == "GET, POST" && r.Method == http.MethodPost) {
			w.Header().Set("Allow", allow)
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Method not allowed.")
			return
		}
		handler(w, r)
	})
}

func (a *API) live(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
}

func (a *API) readiness(w http.ResponseWriter, r *http.Request) {
	if !a.ready.Load() {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "Service is not ready.")
		return
	}
	// Check persistence connectivity without loading workflow definitions.
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.checkReady(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "Service is not ready.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}
