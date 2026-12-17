package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"sync"
	"unicode/utf8"

	"github.com/jyork/pandectrun/internal/engine"
)

var (
	// ErrExecutionServiceBusy indicates that the local execution slot is occupied.
	ErrExecutionServiceBusy = errors.New("execution service is busy")
	// ErrExecutionServiceClosed indicates that shutdown has begun.
	ErrExecutionServiceClosed = errors.New("execution service is shutting down")
)

// ExecutionService coordinates persisted workflow execution independently of
// HTTP. It admits one execution at a time in this initial single-process
// implementation; it does not maintain a durable queue or recover old work.
// Its registry must be fully initialized before any calls to Start.
type ExecutionService struct {
	workflows  engine.WorkflowDefinitionRepository
	repository engine.ExecutionRepository
	scheduler  *engine.Scheduler

	mu           sync.Mutex
	busy         bool
	closing      bool
	drained      chan struct{}
	activeID     engine.ExecutionID
	cancelActive context.CancelFunc
}

// NewExecutionService constructs an execution service.
//
// Parameters:
//   - workflows: repository used to resolve immutable workflow definitions.
//   - repository: authoritative execution store.
//   - scheduler: scheduler configured with repository and the step registry.
//
// Returns:
//   - *ExecutionService: service initially accepting work.
func NewExecutionService(workflows engine.WorkflowDefinitionRepository, repository engine.ExecutionRepository, scheduler *engine.Scheduler) *ExecutionService {
	return &ExecutionService{
		workflows:  workflows,
		repository: repository,
		scheduler:  scheduler,
		drained:    make(chan struct{}),
	}
}

// Start resolves an immutable workflow version, persists a new execution and
// schedules it in the background. No work is accepted while the slot is busy
// or shutdown is in progress.
//
// Parameters:
//   - ctx: controls admission and persistence, not background execution.
//   - workflowID: identifies the stored workflow.
//   - version: exact positive version, or nil to resolve the latest version.
//   - input: optional JSON workflow input. Nil represents absent input.
//
// Returns:
//   - engine.ExecutionID: the new execution ID after successful persistence.
//   - error: validation, admission or repository error, or nil on acceptance.
func (s *ExecutionService) Start(ctx context.Context, workflowID string, version *int, input json.RawMessage) (engine.ExecutionID, error) {
	if err := engine.ValidateWorkflowID(workflowID); err != nil {
		return "", err
	}
	if version != nil && (*version <= 0 || *version > math.MaxInt32) {
		return "", fmt.Errorf("%w: invalid workflow version", engine.ErrInvalidInput)
	}
	if input != nil && (!json.Valid(input) || !utf8.Valid(input)) {
		return "", fmt.Errorf("%w: invalid execution input JSON", engine.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	if err := s.reserve(); err != nil {
		return "", err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			s.release()
		}
	}()

	var def engine.WorkflowDefinition
	var err error
	if version == nil {
		def, err = s.workflows.GetLatestWorkflow(ctx, workflowID)
	} else {
		def, err = s.workflows.GetWorkflow(ctx, workflowID, *version)
	}
	if err != nil {
		return "", err
	}

	id, err := s.scheduler.CreateExecution(ctx, def, input)
	if err != nil {
		return "", err
	}

	// Acceptance occurs when CreateExecution succeeds. Even if the caller
	// disconnects immediately afterward, the accepted work remains owned.
	workCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.activeID = id
	s.cancelActive = cancel
	s.mu.Unlock()

	handedOff = true
	go s.run(workCtx, cancel, id, def)
	return id, nil
}

// Get returns the persisted execution identified by id. ctx controls the read.
func (s *ExecutionService) Get(ctx context.Context, id engine.ExecutionID) (engine.Execution, error) {
	return s.repository.GetExecution(ctx, id)
}

// List returns persisted executions matching query. ctx controls the read.
func (s *ExecutionService) List(ctx context.Context, query engine.ExecutionQuery) ([]engine.Execution, error) {
	return s.repository.ListExecutions(ctx, query)
}

// Events returns the persisted lifecycle history for id. ctx controls the read.
func (s *ExecutionService) Events(ctx context.Context, id engine.ExecutionID) ([]engine.ExecutionEvent, error) {
	return s.repository.ListEvents(ctx, id)
}

// Cancel persists cancellation intent before signalling locally owned work.
// Requests for executions not owned by this process only persist intent.
//
// Parameters:
//   - ctx: controls the cancellation request's persistence.
//   - id: identifies the execution to cancel.
//
// Returns:
//   - error: nil when intent was recorded or already effective, or a repository
//     error. A nil return does not guarantee that work has stopped.
func (s *ExecutionService) Cancel(ctx context.Context, id engine.ExecutionID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.repository.RequestCancellation(ctx, id); err != nil {
		return err
	}

	s.mu.Lock()
	var cancel context.CancelFunc
	if s.activeID == id {
		cancel = s.cancelActive
	}
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

// Shutdown stops admission and waits for accepted work, including in-progress
// creation, to finish. It does not cancel work automatically. The caller must
// not close the repository until outstanding work and other requests finish.
//
// Parameters:
//   - ctx: bounds the wait for the service to drain.
//
// Returns:
//   - error: nil when drained, or ctx.Err() when the wait expires.
//     Shutdown may be called again to wait for remaining work.
func (s *ExecutionService) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		if !s.busy {
			close(s.drained)
		}
	}
	s.mu.Unlock()

	// Prefer a completed drain even when the waiting context has expired.
	select {
	case <-s.drained:
		return nil
	default:
	}

	select {
	case <-s.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// reserve takes the local execution slot without holding the mutex during I/O.
func (s *ExecutionService) reserve() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closing {
		return ErrExecutionServiceClosed
	}
	if s.busy {
		return ErrExecutionServiceBusy
	}
	s.busy = true
	return nil
}

// release removes the active execution and makes the slot available, or
// signals a completed drain if shutdown is in progress.
func (s *ExecutionService) release() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.activeID = ""
	s.cancelActive = nil
	s.busy = false
	if s.closing {
		close(s.drained)
	}
}

// run owns accepted work until the scheduler returns.
func (s *ExecutionService) run(ctx context.Context, cancel context.CancelFunc, id engine.ExecutionID, def engine.WorkflowDefinition) {
	defer s.release()
	defer cancel()

	if err := s.scheduler.Run(ctx, id, def); err != nil {
		// The repository is authoritative. Avoid logging arbitrary step errors
		// that may contain workflow inputs, outputs or credentials.
		log.Printf("Execution %s ended without successful scheduler completion", id)
	}
}
