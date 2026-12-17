package app

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jyork/pandectrun/internal/engine"
	"github.com/jyork/pandectrun/internal/persistence/memory"
)

type executionTestStep func(context.Context, engine.StepInput) (engine.StepResult, error)

func (s executionTestStep) Execute(ctx context.Context, input engine.StepInput) (engine.StepResult, error) {
	return s(ctx, input)
}

func newTestExecutionService(t *testing.T, step executionTestStep) (*ExecutionService, engine.WorkflowDefinitionRepository, engine.ExecutionRepository) {
	t.Helper()
	workflows := memory.NewWorkflowDefinitionRepository()
	repository := memory.NewExecutionRepository()
	registry := engine.NewRegistry()
	if err := registry.Register("test", step); err != nil {
		t.Fatal(err)
	}
	for _, version := range []int{1, 2} {
		def := engine.WorkflowDefinition{ID: "example", Version: version, Steps: []engine.StepDefinition{
			{ID: "first", Type: "test"},
			{ID: "second", Type: "test", DependsOn: []string{"first"}},
		}}
		if err := workflows.CreateWorkflow(context.Background(), def); err != nil {
			t.Fatal(err)
		}
	}
	return NewExecutionService(workflows, repository, engine.NewScheduler(registry, repository)), workflows, repository
}

// TestExecutionServiceStart verifies that acceptance persists the chosen
// version, work survives request cancellation and a new definition does not
// change an already accepted execution.
func TestExecutionServiceStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan engine.StepInput, 2)
	proceed := make(chan struct{})
	defer close(proceed)

	service, workflows, repository := newTestExecutionService(t, func(workCtx context.Context, input engine.StepInput) (engine.StepResult, error) {
		started <- input
		select {
		case <-proceed:
			return engine.StepResult{Output: json.RawMessage("42")}, nil
		case <-workCtx.Done():
			return engine.StepResult{}, workCtx.Err()
		case <-ctx.Done():
			return engine.StepResult{}, ctx.Err()
		}
	})

	requestCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	id, err := service.Start(requestCtx, "example", nil, json.RawMessage("7"))
	if err != nil || id == "" {
		t.Fatalf("Start() = %q, %v", id, err)
	}
	disconnect()

	select {
	case in := <-started:
		if in.ExecutionID != id || string(in.Context.Input) != "7" {
			t.Fatalf("unexpected step input: %+v", in)
		}
	case <-ctx.Done():
		t.Fatal("step did not start")
	}
	execution, err := service.Get(ctx, id)
	if err != nil || execution.WorkflowVersion != 2 || execution.Status != engine.ExecutionRunning {
		t.Fatalf("unexpected accepted execution: %+v, %v", execution, err)
	}

	if err := workflows.CreateWorkflow(ctx, engine.WorkflowDefinition{ID: "example", Version: 3, Steps: []engine.StepDefinition{
		{ID: "replacement", Type: "test"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Start(ctx, "example", nil, nil); !errors.Is(err, ErrExecutionServiceBusy) {
		t.Fatalf("second Start() = %v, want busy", err)
	}

	// Shutdown must reject new work while allowing the accepted execution
	// to finish. A cancelled wait must not silently discard that work.
	waitCtx, stopWaiting := context.WithCancel(ctx)
	stopWaiting()
	if err := service.Shutdown(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown() = %v, want cancellation", err)
	}
	if _, err := service.Start(ctx, "example", nil, nil); !errors.Is(err, ErrExecutionServiceClosed) {
		t.Fatalf("Start() after shutdown = %v, want closed", err)
	}

	for range 2 {
		select {
		case proceed <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("accepted work did not continue")
		}
	}
	if err := service.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	execution, err = service.Get(ctx, id)
	if err != nil || execution.Status != engine.ExecutionCompleted || execution.WorkflowVersion != 2 {
		t.Fatalf("unexpected completed execution: %+v, %v", execution, err)
	}
	steps, err := repository.ListStepExecutions(ctx, id)
	if err != nil || len(steps) != 2 || steps[1].StepID != "second" {
		t.Fatalf("unexpected pinned version steps: %+v, %v", steps, err)
	}
	all, err := service.List(ctx, engine.ExecutionQuery{WorkflowID: "example"})
	if err != nil || len(all) != 1 {
		t.Fatalf("expected one accepted execution, got %+v, %v", all, err)
	}
}

// TestExecutionServiceCancel verifies persisted intent precedes interruption
// and cancellation does not leave a running attempt or pending dependent step.
func TestExecutionServiceCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	service, _, repository := newTestExecutionService(t, func(workCtx context.Context, _ engine.StepInput) (engine.StepResult, error) {
		close(started)
		select {
		case <-workCtx.Done():
			return engine.StepResult{}, workCtx.Err()
		case <-ctx.Done():
			return engine.StepResult{}, ctx.Err()
		}
	})
	version := 1
	id, err := service.Start(ctx, "example", &version, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("step did not start")
	}
	if err := service.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := service.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.Cancel(ctx, id); err != nil {
		t.Fatalf("repeated Cancel() = %v", err)
	}

	execution, err := service.Get(ctx, id)
	if err != nil || execution.Status != engine.ExecutionCancelled || execution.WorkflowVersion != 1 {
		t.Fatalf("unexpected execution: %+v, %v", execution, err)
	}
	steps, err := repository.ListStepExecutions(ctx, id)
	if err != nil || len(steps) != 2 {
		t.Fatalf("unexpected steps: %+v, %v", steps, err)
	}
	for _, step := range steps {
		if step.Status != engine.StepCancelled {
			t.Fatalf("step not cancelled: %+v", step)
		}
	}
	attempts, err := repository.ListStepAttempts(ctx, steps[0].ID)
	if err != nil || len(attempts) != 1 || attempts[0].Status != engine.StepAttemptCancelled {
		t.Fatalf("unexpected attempts: %+v, %v", attempts, err)
	}
	attempts, err = repository.ListStepAttempts(ctx, steps[1].ID)
	if err != nil || len(attempts) != 0 {
		t.Fatalf("dependent step must not start: %+v, %v", attempts, err)
	}
	events, err := service.Events(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var types []engine.ExecutionEventType
	for _, event := range events {
		types = append(types, event.Type)
	}
	want := []engine.ExecutionEventType{
		engine.EventExecutionCreated, engine.EventExecutionStarted,
		engine.EventStepStarted, engine.EventStepAttemptStarted,
		engine.EventExecutionCancelRequested, engine.EventStepCancelled,
		engine.EventStepCancelled, engine.EventExecutionCancelled,
	}
	if !reflect.DeepEqual(types, want) {
		t.Fatalf("events = %v, want %v", types, want)
	}
}

// TestExecutionServiceRejectsInvalidRequests ensures failed admissions create
// no execution and do not permanently occupy the execution slot.
func TestExecutionServiceRejectsInvalidRequests(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	service, _, _ := newTestExecutionService(t, func(context.Context, engine.StepInput) (engine.StepResult, error) {
		return engine.StepResult{}, nil
	})
	zero, missing := 0, 99
	for _, tc := range []struct {
		id      string
		version *int
		input   json.RawMessage
		want    error
	}{
		{"example", &zero, nil, engine.ErrInvalidInput},
		{"example", &missing, nil, engine.ErrNotFound},
		{"missing", nil, nil, engine.ErrNotFound},
		{"example", nil, json.RawMessage("{"), engine.ErrInvalidInput},
		{"bad/id", nil, nil, engine.ErrInvalidInput},
	} {
		id, err := service.Start(ctx, tc.id, tc.version, tc.input)
		if id != "" || !errors.Is(err, tc.want) {
			t.Fatalf("Start(%q) = %q, %v, want %v", tc.id, id, err, tc.want)
		}
	}
	executions, err := service.List(ctx, engine.ExecutionQuery{})
	if err != nil || len(executions) != 0 {
		t.Fatalf("rejected work was persisted: %+v, %v", executions, err)
	}
	if _, err := service.Start(ctx, "example", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := service.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
