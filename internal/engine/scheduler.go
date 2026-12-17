package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/cinar/resile"
)

// Scheduler executes validated workflow definitions sequentially and persists
// execution, step, attempt, and event history through an ExecutionRepository.
type Scheduler struct {
	registry   *Registry
	repository ExecutionRepository
}

// NewScheduler constructs a scheduler using registry to resolve step
// implementations and repository as the authoritative execution store.
//
// Parameters:
//   - registry: the registry used to resolve workflow step implementations.
//   - repository: the authoritative store for execution lifecycle state.
//
// Returns:
//   - *Scheduler: a scheduler configured with registry and repository.
func NewScheduler(registry *Registry, repository ExecutionRepository) *Scheduler {
	return &Scheduler{registry: registry, repository: repository}
}

// Execute runs one workflow execution and returns its repository-assigned ID.
// Step execution is sequential in v1; configured retry policies may cause a
// logical step to have multiple persisted attempts before it reaches a terminal state.
//
// Parameters:
//   - ctx: controls cancellation and deadlines for the workflow execution.
//   - def: the immutable workflow definition to validate and execute.
//   - input: the workflow input persisted with the execution and exposed to steps.
//
// Returns:
//   - ExecutionID: the repository-assigned execution ID. After creation succeeds,
//     the ID is returned even when execution later fails.
//   - error: nil when the workflow completes successfully; otherwise the
//     validation, repository, cancellation, or step error that stopped execution.
func (s *Scheduler) Execute(ctx context.Context, def WorkflowDefinition, input json.RawMessage) (ExecutionID, error) {
	executionID, err := s.CreateExecution(ctx, def, input)
	if err != nil {
		return "", err
	}
	return executionID, s.Run(ctx, executionID, def)
}

// CreateExecution validates the definition and persists a pending execution.
// It does not start any work.
//
// Parameters:
//   - ctx: controls the creation operation.
//   - def: workflow definition whose identity is recorded.
//   - input: JSON input to persist with the execution.
//
// Returns:
//   - ExecutionID: the assigned ID, or an empty ID on failure.
//   - error: validation or repository error, or nil on success.
func (s *Scheduler) CreateExecution(ctx context.Context, def WorkflowDefinition, input json.RawMessage) (ExecutionID, error) {
	if err := ValidateWorkflow(def); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if s.registry == nil || s.repository == nil {
		return "", fmt.Errorf("scheduler dependencies are required")
	}
	if input != nil && !json.Valid(input) {
		return "", fmt.Errorf("%w: invalid execution input JSON", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	executionID, err := s.repository.CreateExecution(ctx, NewExecution{
		WorkflowID:      def.ID,
		WorkflowVersion: def.Version,
		Input:           input,
	})
	if err != nil {
		return "", fmt.Errorf("create execution: %w", err)
	}
	return executionID, nil
}

// Run processes a newly created pending execution. It does not create a new
// execution, retry a previously started execution or recover an interrupted one.
// The pending-to-running transition must succeed before any steps are created.
// The caller must own the execution; this is not a distributed lease.
//
// Parameters:
//   - ctx: controls cancellation and deadlines for the work.
//   - executionID: identifies the execution created for this invocation.
//   - def: the definition matching the recorded workflow ID and version.
//
// Returns:
//   - error: nil on completion; otherwise the validation, lifecycle, step,
//     cancellation or repository error that stopped execution.
func (s *Scheduler) Run(ctx context.Context, executionID ExecutionID, def WorkflowDefinition) (runErr error) {
	if err := ValidateWorkflow(def); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if s.registry == nil || s.repository == nil {
		return fmt.Errorf("scheduler dependencies are required")
	}

	// Claim the execution independently of work cancellation so that a
	// cancellation arriving before the goroutine starts can be finalized.
	execution, err := s.claimExecution(ctx, executionID, def)
	if err != nil {
		return err
	}

	// The work context may be cancelled during any repository call or
	// retry wait. Re-read persisted state using a bounded cleanup context.
	defer func() {
		if runErr != nil && (ctx.Err() != nil || errors.Is(runErr, context.Canceled)) {
			runErr = errors.Join(runErr, s.finishCancellation(ctx, executionID))
		}
	}()

	if err := ctx.Err(); err != nil {
		return err
	}

	stepIDs := make(map[string]StepExecutionID, len(def.Steps))
	statuses := make(map[string]StepStatus, len(def.Steps))
	for _, step := range def.Steps {
		stepID, createErr := s.repository.CreateStepExecution(ctx, NewStepExecution{
			ExecutionID: executionID,
			StepID:      step.ID,
		})
		if createErr != nil {
			return fmt.Errorf("create step %q: %w", step.ID, createErr)
		}
		stepIDs[step.ID] = stepID
		statuses[step.ID] = StepPending
	}

	workflowContext := WorkflowContext{
		Input: cloneRawMessage(execution.Input),
		Steps: make(map[string]json.RawMessage, len(def.Steps)),
	}

	completed := 0
	for completed < len(def.Steps) {
		if err := ctx.Err(); err != nil {
			return err
		}

		execution, err := s.repository.GetExecution(ctx, executionID)
		if err != nil {
			return fmt.Errorf("load execution: %w", err)
		}
		if execution.Status == ExecutionCancelRequested {
			return context.Canceled
		}

		runnable := RunnableSteps(def, statuses)
		if len(runnable) == 0 {
			err := fmt.Errorf("workflow has no runnable steps before completion")
			_ = s.repository.FailExecution(ctx, executionID, ExecutionError{Kind: ErrorTerminal, Message: err.Error()})
			return err
		}

		// v1 intentionally runs one eligible step at a time. RunnableSteps
		// exposes future parallelism while preserving deterministic behavior now.
		stepDef := runnable[0]
		implementation, ok := s.registry.Get(stepDef.Type)
		if !ok {
			err := fmt.Errorf("step type %q is not registered", stepDef.Type)
			_ = s.repository.FailExecution(ctx, executionID, ExecutionError{Kind: ErrorTerminal, Message: err.Error()})
			return err
		}

		stepExecutionID := stepIDs[stepDef.ID]
		if err := s.repository.StartStep(ctx, stepExecutionID); err != nil {
			return fmt.Errorf("start step %q: %w", stepDef.ID, err)
		}
		statuses[stepDef.ID] = StepRunning

		result, stepErr := s.executeStep(ctx, executionID, stepExecutionID, stepDef, implementation, workflowContext)
		if stepErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			execErr := ExecutionError{Kind: ErrorTerminal, Message: stepErr.Error()}
			if err := s.repository.FailStep(ctx, stepExecutionID, execErr); err != nil {
				return fmt.Errorf("fail step %q: %w", stepDef.ID, err)
			}
			statuses[stepDef.ID] = StepFailed
			if err := s.repository.FailExecution(ctx, executionID, execErr); err != nil {
				return fmt.Errorf("fail execution after step %q: %w", stepDef.ID, err)
			}
			return fmt.Errorf("step %q failed: %w", stepDef.ID, stepErr)
		}

		if err := s.repository.CompleteStep(ctx, stepExecutionID, result.Output); err != nil {
			return fmt.Errorf("complete step %q: %w", stepDef.ID, err)
		}

		workflowContext.Steps[stepDef.ID] = cloneRawMessage(result.Output)
		statuses[stepDef.ID] = StepCompleted
		completed++
	}

	if err := s.repository.CompleteExecution(ctx, executionID, nil); err != nil {
		return fmt.Errorf("complete execution: %w", err)
	}
	return nil
}

const cancellationCleanupTimeout = 5 * time.Second

// claimExecution verifies the recorded identity and acquires the pending
// execution. A cancellation request that wins the start race is finalized
// without invoking any steps.
func (s *Scheduler) claimExecution(ctx context.Context, id ExecutionID, def WorkflowDefinition) (Execution, error) {
	claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancellationCleanupTimeout)
	defer cancel()

	execution, err := s.repository.GetExecution(claimCtx, id)
	if err != nil {
		return Execution{}, fmt.Errorf("load execution: %w", err)
	}
	if execution.WorkflowID != def.ID || execution.WorkflowVersion != def.Version {
		return Execution{}, fmt.Errorf("%w: execution workflow identity does not match definition", ErrInvalidInput)
	}
	if execution.Status == ExecutionCancelRequested && execution.StartedAt == nil {
		return Execution{}, errors.Join(context.Canceled, s.finishCancellation(ctx, id))
	}
	if execution.Status != ExecutionPending {
		return Execution{}, ErrInvalidTransition
	}
	if err := s.repository.StartExecution(claimCtx, id); err != nil {
		if errors.Is(err, ErrInvalidTransition) {
			current, getErr := s.repository.GetExecution(claimCtx, id)
			if getErr == nil && current.Status == ExecutionCancelRequested && current.StartedAt == nil {
				return Execution{}, errors.Join(context.Canceled, s.finishCancellation(ctx, id))
			}
		}
		return Execution{}, fmt.Errorf("start execution: %w", err)
	}
	return execution, nil
}

// finishCancellation records cancellation intent if necessary and terminates
// unfinished attempts and steps before completing the parent execution.
// Completed and failed records are not overwritten.
func (s *Scheduler) finishCancellation(ctx context.Context, id ExecutionID) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancellationCleanupTimeout)
	defer cancel()

	execution, err := s.repository.GetExecution(cleanupCtx, id)
	if err != nil {
		return fmt.Errorf("load execution for cancellation: %w", err)
	}
	switch execution.Status {
	case ExecutionCompleted, ExecutionFailed, ExecutionCancelled:
		return nil
	}
	if err := s.repository.RequestCancellation(cleanupCtx, id); err != nil {
		return fmt.Errorf("request cancellation: %w", err)
	}
	steps, err := s.repository.ListStepExecutions(cleanupCtx, id)
	if err != nil {
		return fmt.Errorf("list steps for cancellation: %w", err)
	}
	for _, step := range steps {
		if step.Status != StepPending && step.Status != StepRunning {
			continue
		}
		attempts, err := s.repository.ListStepAttempts(cleanupCtx, step.ID)
		if err != nil {
			return fmt.Errorf("list attempts for cancellation: %w", err)
		}
		for _, attempt := range attempts {
			if attempt.Status == StepAttemptRunning {
				if err := s.repository.CancelStepAttempt(cleanupCtx, attempt.ID); err != nil {
					return fmt.Errorf("cancel attempt: %w", err)
				}
			}
		}
		if err := s.repository.CancelStep(cleanupCtx, step.ID); err != nil {
			return fmt.Errorf("cancel step: %w", err)
		}
	}
	if err := s.repository.CompleteCancellation(cleanupCtx, id); err != nil {
		return fmt.Errorf("complete cancellation: %w", err)
	}
	return nil
}

// executeStep runs one logical step and persists every invocation as a distinct
// StepAttempt. Resile owns retry timing; PandectRun owns retry eligibility,
// persistence, and lifecycle events.
//
// Parameters:
//   - ctx: controls cancellation and deadlines for the logical step.
//   - executionID: identifies the parent workflow execution.
//   - stepExecutionID: identifies the persisted logical step execution.
//   - stepDef: defines the step configuration and retry policy.
//   - implementation: executes each attempt and may optionally classify retries.
//   - workflowContext: contains workflow input and completed dependency outputs.
//
// Returns:
//   - StepResult: the successful result from the final attempt.
//   - error: nil on success; otherwise the final step, cancellation, or
//     repository error that prevented completion.
func (s *Scheduler) executeStep(
	ctx context.Context,
	executionID ExecutionID,
	stepExecutionID StepExecutionID,
	stepDef StepDefinition,
	implementation Step,
	workflowContext WorkflowContext,
) (StepResult, error) {
	maxAttempts := stepDef.Retry.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 1
	}

	attemptNumber := uint(0)
	var lastStepErr error
	action := func(attemptCtx context.Context) (StepResult, error) {
		if err := attemptCtx.Err(); err != nil {
			return StepResult{}, Permanent(err)
		}
		attemptNumber++

		attemptID, err := s.repository.CreateStepAttempt(attemptCtx, NewStepAttempt{
			StepExecutionID: stepExecutionID,
			Attempt:         attemptNumber,
		})
		if err != nil {
			return StepResult{}, fmt.Errorf("create attempt for step %q: %w", stepDef.ID, err)
		}

		if err := attemptCtx.Err(); err != nil {
			return StepResult{}, Permanent(err)
		}
		result, stepErr := implementation.Execute(attemptCtx, StepInput{
			ExecutionID: executionID,
			Step:        stepDef,
			Context:     workflowContext,
		})
		if stepErr == nil {
			if err := s.repository.CompleteStepAttempt(attemptCtx, attemptID); err != nil {
				return StepResult{}, fmt.Errorf("complete attempt for step %q: %w", stepDef.ID, err)
			}
			return result, nil
		}

		lastStepErr = stepErr

		if err := attemptCtx.Err(); err != nil {
			return StepResult{}, Permanent(err)
		}

		retryable := s.isRetryable(stepDef.Retry, implementation, stepErr)
		kind := ErrorTerminal
		if retryable {
			kind = ErrorRetryable
		}
		execErr := ExecutionError{Kind: kind, Message: stepErr.Error()}
		if err := s.repository.FailStepAttempt(attemptCtx, attemptID, execErr); err != nil {
			return StepResult{}, fmt.Errorf("fail attempt for step %q: %w", stepDef.ID, err)
		}

		if retryable && attemptNumber < maxAttempts {
			if err := s.repository.RecordStepRetryScheduled(attemptCtx, attemptID); err != nil {
				return StepResult{}, fmt.Errorf("record retry for step %q: %w", stepDef.ID, err)
			}
		}

		if !retryable {
			return StepResult{}, Permanent(stepErr)
		}
		return StepResult{}, stepErr
	}

	if maxAttempts == 1 {
		result, err := action(ctx)
		return result, unwrapPermanent(err)
	}

	options := []resile.Option{
		resile.WithMaxAttempts(maxAttempts),
		resile.WithRetryIfFunc(func(err error) bool {
			return !IsPermanent(err)
		}),
	}
	if stepDef.Retry.BaseDelay > 0 {
		options = append(options, resile.WithBaseDelay(stepDef.Retry.BaseDelay))
	}
	if stepDef.Retry.MaxDelay > 0 {
		options = append(options, resile.WithMaxDelay(stepDef.Retry.MaxDelay))
	}

	result, err := resile.Do(ctx, action, options...)
	if err != nil {
		if ctx.Err() != nil {
			return StepResult{}, ctx.Err()
		}
		if lastStepErr != nil {
			return StepResult{}, unwrapPermanent(lastStepErr)
		}
		return StepResult{}, unwrapPermanent(err)
	}
	return result, nil
}

// isRetryable applies PandectRun's retry precedence. Retries require more than
// one configured attempt, explicit permanent errors always stop retries, and an
// optional step classifier decides otherwise-unclassified errors.
//
// Parameters:
//   - policy: the retry policy configured for the step.
//   - implementation: the step implementation, which may implement RetryClassifier.
//   - err: the error returned by the most recent attempt.
//
// Returns:
//   - bool: true when another attempt is eligible under PandectRun's retry
//     classification rules; otherwise false.
func (s *Scheduler) isRetryable(policy RetryPolicy, implementation Step, err error) bool {
	if policy.MaxAttempts <= 1 {
		return false
	}
	if IsPermanent(err) {
		return false
	}
	if classifier, ok := implementation.(RetryClassifier); ok {
		return classifier.IsRetryable(err)
	}
	return true
}

// unwrapPermanent returns the underlying step error when retry classification
// wrapped it as permanent, keeping PandectRun's control marker out of user-facing errors.
//
// Parameters:
//   - err: the error that may contain a PermanentError wrapper.
//
// Returns:
//   - error: the underlying step error when permanent, err when it is not
//     permanent, or nil when err is nil.
func unwrapPermanent(err error) error {
	if err == nil {
		return nil
	}

	var permanentErr *PermanentError
	if errors.As(err, &permanentErr) && permanentErr.Err != nil {
		return permanentErr.Err
	}
	return err
}

// cloneRawMessage returns a copy of value so callers cannot mutate persisted or
// accumulated workflow state through a shared byte slice.
//
// Parameters:
//   - value: the raw JSON bytes to copy.
//
// Returns:
//   - json.RawMessage: an independent copy of value, or nil when value is nil.
func cloneRawMessage(value json.RawMessage) json.RawMessage {
	if value == nil {
		return nil
	}
	copyValue := make(json.RawMessage, len(value))
	copy(copyValue, value)
	return copyValue
}
