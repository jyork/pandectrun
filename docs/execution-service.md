# Execution service

The application execution service connects persisted workflow definitions to the
scheduler without depending on the HTTP transport. It is available to Go callers
through the application; execution REST endpoints are planned separately.

## Starting an execution

1. A caller supplies a workflow ID, an optional version and optional JSON input.
   A supplied version must be a positive signed 32-bit integer. If omitted, the
   definition repository resolves the highest stored version.
2. The service reserves its local execution slot and loads the immutable
   definition. A missing definition, invalid request or unavailable slot
   returns an error without creating an execution.
3. The scheduler persists a new pending execution using the exact resolved
   workflow ID, version and input. The execution's repository-assigned UUID is
   returned to the caller as soon as the work has been accepted.
4. A background goroutine starts that execution and runs the steps using the
   resolved definition and persisted input. A subsequently created workflow
   version does not affect it.

`Scheduler.Execute` remains a synchronous convenience for engine callers.
It uses the same create and run operations. The run operation checks the
persisted workflow identity and atomically transitions the execution from
pending to running before creating step records. It is not a resume or replay API.

The service admits one execution at a time per process, including an execution
being created. A busy service rejects new work rather than creating an
unbounded in-memory queue. Step processing remains sequential. Registry entries
must be installed before submitting executions; the server does not yet ship
concrete step implementations. An unregistered step type fails the execution
when the scheduler encounters it.

## Cancellation and status

Execution status, lists and lifecycle events are read from the execution
repository, not a separate in-memory status model. Cancellation persists
`cancel_requested` before signalling the active work context if the execution
is locally owned. The request is best-effort: a completed or failed outcome
may win the race. If no local work owns an execution, cancellation only
records intent; it does not claim or replay that execution.

The scheduler checks for persisted cancellation between steps. When local
cancellation interrupts a running step or retry wait, it stops further
attempts and uses a fresh, five-second cleanup context to cancel unfinished
attempts and steps before marking the execution cancelled. Work that has
already reached a terminal state is not rewritten. A step must cooperate
with context cancellation; external side effects cannot be undone by it.
Errors observed after work cancellation may be treated as cancellation rather
than as retryable step errors.

Cancellation before the execution starts prevents any step from running.
Cancellation and persistence errors can leave incomplete records if cleanup
itself fails. An accepted execution is not tied to the initiating request's
context; disconnecting a client does not cancel accepted work.

## Shutdown

The service stops accepting new work when shutdown begins and drains its
admitted execution, including any in-progress creation. It does not
automatically cancel work. The caller supplies the shutdown deadline and must
finish other repository operations before closing the application.

The server drains HTTP requests first, then waits for the execution service
using the same configured shutdown deadline. If the wait expires, the command
returns an error and exits without explicitly closing a repository still in use.
A forced exit does not pretend that unfinished work completed or was cancelled.

## Deliberate limits

- No durable queue, automatic crash recovery, distributed ownership or leases.
  An execution interrupted by a crash or shutdown timeout may remain pending,
  running or cancel-requested. It is not automatically restarted.
- No execution request idempotency, execution-level timeout policy or retry of a
  whole execution yet.
- No workflow definition schema changes or foreign keys to legacy executions.
- No execution HTTP endpoints in this change. Their status codes, error
  mapping, execution ID validation and request schema will be defined in the
  next API PR.
- No new configuration environment variables. Moving to structured file-based
  configuration is planned; see [REST API foundation](rest-api.md#future-configuration-improvements).
