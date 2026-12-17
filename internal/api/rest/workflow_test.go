package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jyork/pandectrun/internal/app"
	"github.com/jyork/pandectrun/internal/persistence/memory"
)

// TestWorkflowRoutes verifies creation, retrieval, ordering and transport errors.
func TestWorkflowRoutes(t *testing.T) {
	api := New(app.NewWorkflowService(memory.NewWorkflowDefinitionRepository()), 1024, func(ctx context.Context) error {
		return ctx.Err()
	})
	handler := api.Handler()
	body := `{"id":"example","version":1,"steps":[{"id":"a","type":"test"}]}`
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/health/live", "", 200},
		{"GET", "/health/ready", "", 200},
		{"GET", "/api/v1/workflows", "", 200},
		{"POST", "/api/v1/workflows", body, 201},
		{"POST", "/api/v1/workflows", body, 409},
		{"GET", "/api/v1/workflows/example", "", 200},
		{"GET", "/api/v1/workflows/example/versions", "", 200},
		{"GET", "/api/v1/workflows/example/versions/1", "", 200},
		{"GET", "/api/v1/workflows/example/versions/2", "", 404},
		{"GET", "/api/v1/workflows/example/versions/0", "", 400},
		{"GET", "/api/v1/workflows/missing", "", 404},
		{"GET", "/api/v1/workflows/bad%2Fid", "", 400},
		{"GET", "/api/v1/workflows/bad%20id/versions", "", 400},
		{"GET", "/api/v1/workflows/bad.id/versions/1", "", 400},
		{"POST", "/api/v1/workflows", `{"id":"bad/id","version":1,"steps":[{"id":"a","type":"test"}]}`, 422},
		{"POST", "/api/v1/workflows", "{", 400},
		{"POST", "/api/v1/workflows", body + " {}", 400},
		{"POST", "/api/v1/workflows", `{"unknown":1}`, 400},
		{"POST", "/api/v1/workflows", `{"id":"bad","version":1}`, 422},
		{"POST", "/api/v1/workflows", strings.Repeat(" ", 2048), 413},
		{"DELETE", "/api/v1/workflows/example", "", 405},
		{"GET", "/missing", "", 404},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != tc.status || w.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("status=%d body=%s, want %d", w.Code, w.Body.String(), tc.status)
			}
			if tc.status == 201 && w.Header().Get("Location") != "/api/v1/workflows/example/versions/1" {
				t.Fatal("incorrect Location")
			}
		})
	}
	// Readiness changes during shutdown without affecting liveness.
	api.SetReady(false)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatal("expected unavailable readiness")
	}
}

// TestReadinessFailure verifies that an unavailable dependency produces a
// sanitized 503 response while liveness remains unaffected.
func TestReadinessFailure(t *testing.T) {
	api := New(app.NewWorkflowService(memory.NewWorkflowDefinitionRepository()), 1024, func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("readiness check must have a deadline")
		}
		return errors.New("private database error")
	})
	handler := api.Handler()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "private database error") {
		t.Fatalf("unexpected readiness response: %d %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/live", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("unexpected liveness status: %d", w.Code)
	}
}
