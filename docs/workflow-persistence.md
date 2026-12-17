# Workflow definition persistence

WorkflowDefinitionRepository is independent of ExecutionRepository. Both adapters
store immutable versions identified by (workflow ID, version). Callers assign
positive signed 32-bit versions; gaps and out-of-order insertion are permitted.
Duplicate creation returns ErrAlreadyExists, including concurrent creation.
Latest means the highest version, not the most recently inserted version.
There are no update or delete methods. Direct SQL administrators remain trusted.

The PostgreSQL schema normalizes workflow headers, steps and dependency edges.
Composite foreign keys constrain both ends of each edge to the same version.
Positions preserve declaration and dependency order. Retry durations use signed
64-bit nanoseconds, matching Go time.Duration. Only step-specific config uses
JSONB; SQL NULL and JSON null are distinct. JSONB may canonicalize JSON text.
The memory adapter returns detached copies. Both validate workflow structure, including acyclicity,
duplicate edges, retry bounds and JSON syntax before creation. Registry and
step-specific semantic validation remain execution concerns. PostgreSQL JSONB
has additional representational limits (such as escaped NUL and numeric range).

A complete version is inserted in one transaction. Reads use repeatable-read
snapshots and reconstruct ordered step definitions and dependencies. Lists return complete
definitions; pagination and optimized bulk loading are deferred.

Application exposes both repository interfaces. The PostgreSQL workflow adapter
borrows the execution adapter's pool; application cleanup closes it once.

Migration 000002 is additive. Existing execution records and direct scheduler
calls may reference definitions that were never stored. Therefore this migration
does not add execution-to-definition foreign keys or change scheduler behavior.
A later API/service integration must establish persisted-definition execution
and a migration/backfill policy before enforcing those references. No existing
execution data is rewritten. Definition immutability is enforced by the
repository API, not by database triggers.

## Workflow identifiers

Workflow IDs are case-sensitive, 1 to 128 ASCII characters, begin with a letter
or digit, and otherwise contain only letters, digits, hyphens and underscores.
Engine validation and repository creation enforce this contract. Existing
stored definitions are not migrated; IDs outside this format cannot be addressed
through the REST API. Step identifiers are unchanged.
