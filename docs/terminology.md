# PandectRun terminology

Use domain terminology when describing persisted entities, repository contracts,
APIs and execution state. Use graph terminology when describing the mathematical
structure of workflow dependencies and the algorithms that operate on it.

## Definition

| Term | Definition |
| --- | --- |
| Workflow | A logical, reusable orchestration process identified by a workflow ID. |
| Workflow definition | An immutable, versioned specification of a workflow, including its step definitions, dependencies and configuration. |
| Workflow version | A specific revision of a workflow, identified by its workflow ID and version number. |
| Step definition | The specification of an individual operation within a workflow definition, including its type, dependencies, configuration and retry policy. |
| Step dependency | A relationship requiring another step to complete before a step becomes eligible for execution. |

## Execution

| Term | Definition |
| --- | --- |
| Workflow execution | An individual invocation of a specific workflow version. |
| Step execution | The runtime instance of a step definition within a workflow execution. |
| Step attempt | An individual attempt to perform a step execution. |
| Execution event | A recorded occurrence associated with the execution lifecycle. |

## Implementation

| Term | Definition |
| --- | --- |
| Step implementation | Executable code registered to perform a particular step type. |
| Registry | The component that associates step types with step implementations. |
| Scheduler | The component responsible for determining and coordinating eligible step executions. |
| Directed acyclic graph (DAG) | The mathematical graph formed by step definitions (vertices) and their dependency relationships (directed edges), with no directed cycles. |

A workflow definition is not synonymous with a DAG: the graph describes its
dependency structure, while the definition also includes identity, version,
configuration and retry policies. DAG, node, edge and traversal are appropriate
in graph validation and scheduling algorithm discussions, not as substitutes
for domain entities in repository contracts or API documentation.

Existing Go identifiers such as Execution and ExecutionRepository refer to
workflow executions and their persistence, respectively. This glossary does not
require renaming existing types, methods or database tables.
