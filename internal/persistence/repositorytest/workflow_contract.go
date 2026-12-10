package repositorytest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jyork/pandectrun/internal/engine"
)

// RunWorkflow verifies immutable version storage, ordering, validation and
// concurrent duplicate creation against a fresh workflow repository.
func RunWorkflow(t *testing.T, factory func(*testing.T) engine.WorkflowDefinitionRepository) {
	t.Helper()
	r := factory(t)
	ctx := context.Background()
	def := engine.WorkflowDefinition{ID: "z", Name: "example", Version: 2, Steps: []engine.StepDefinition{
		{ID: "last", Type: "test", DependsOn: []string{"b", "a"}, Config: json.RawMessage("null"), Retry: engine.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond}},
		{ID: "a", Type: "test"},
		{ID: "b", Type: "test"},
	}}
	if err := r.CreateWorkflow(ctx, def); err != nil {
		t.Fatal(err)
	}
	// Mutating the input and returned slices must not change stored state.
	def.Steps[0].DependsOn[0] = "a"
	def.Steps[0].Config[0] = 'x'
	got, err := r.GetWorkflow(ctx, "z", 2)
	if err != nil || len(got.Steps) != 3 || got.Steps[0].ID != "last" ||
		got.Steps[0].DependsOn[0] != "b" || string(got.Steps[0].Config) != "null" ||
		got.Steps[1].Config != nil || got.Steps[0].Retry.BaseDelay != time.Millisecond {
		t.Fatalf("unexpected stored definition: %+v, %v", got, err)
	}
	got.Steps[0].DependsOn[0] = "a"
	got, err = r.GetLatestWorkflow(ctx, "z")
	if err != nil || got.Steps[0].DependsOn[0] != "b" {
		t.Fatal("stored definition was mutated")
	}
	// Caller-assigned versions may be inserted out of order.
	got.Version = 1
	if err := r.CreateWorkflow(ctx, got); err != nil {
		t.Fatal(err)
	}
	got.ID = "a"
	if err := r.CreateWorkflow(ctx, got); err != nil {
		t.Fatal(err)
	}
	list, err := r.ListWorkflows(ctx)
	if err != nil || len(list) != 2 || list[0].ID != "a" || list[1].Version != 2 {
		t.Fatal("unexpected latest workflow list")
	}
	versions, err := r.ListWorkflowVersions(ctx, "z")
	if err != nil || len(versions) != 2 || versions[0].Version != 1 || versions[1].Version != 2 {
		t.Fatal("unexpected version list")
	}
	if _, err := r.GetWorkflow(ctx, "missing", 1); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal("expected missing definition")
	}
	if _, err := r.GetLatestWorkflow(ctx, "missing"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal("expected missing latest definition")
	}
	empty, err := r.ListWorkflowVersions(ctx, "missing")
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatal("expected empty version list")
	}
	// Invalid graphs must not leave a partial version.
	bad := engine.WorkflowDefinition{ID: "bad", Version: 1, Steps: []engine.StepDefinition{{ID: "a", Type: "test", DependsOn: []string{"missing"}}}}
	if err := r.CreateWorkflow(ctx, bad); !errors.Is(err, engine.ErrInvalidInput) {
		t.Fatal("expected invalid DAG")
	}
	if _, err := r.GetLatestWorkflow(ctx, "bad"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal("invalid definition persisted")
	}
	// Concurrent attempts to create one identity must produce exactly one winner.
	got.ID = "race"
	results := make(chan error, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- r.CreateWorkflow(ctx, got)
		}()
	}
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, engine.ErrAlreadyExists) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("successful creates = %d, want 1", success)
	}
}
