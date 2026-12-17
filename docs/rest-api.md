# REST API foundation

Run go run ./cmd/pandectrun to start the service. The default address is
127.0.0.1:8080. Until authentication is implemented, only literal loopback
IP addresses are accepted. Do not expose this unauthenticated API via a proxy.
PostgreSQL deployments must apply migrations 000001 and 000002 first.

| Method | Path | Result |
| --- | --- | --- |
| GET | /health/live | Process liveness |
| GET | /health/ready | Readiness, including persistence connectivity |
| POST | /api/v1/workflows | Create immutable version; 201 and Location |
| GET | /api/v1/workflows | Latest definitions |
| GET | /api/v1/workflows/{id} | Latest version |
| GET | /api/v1/workflows/{id}/versions | All versions, ascending |
| GET | /api/v1/workflows/{id}/versions/{version} | Exact version |

POST accepts application/json using WorkflowDefinition fields. Versions are
caller-assigned. Workflow IDs are case-sensitive and must match `^[A-Za-z0-9][A-Za-z0-9_-]{0,127}# REST API foundation

Run go run ./cmd/pandectrun to start the service. The default address is
127.0.0.1:8080. Until authentication is implemented, only literal loopback
IP addresses are accepted. Do not expose this unauthenticated API via a proxy.
PostgreSQL deployments must apply migrations 000001 and 000002 first.

| Method | Path | Result |
| --- | --- | --- |
| GET | /health/live | Process liveness |
| GET | /health/ready | Readiness, including persistence connectivity |
| POST | /api/v1/workflows | Create immutable version; 201 and Location |
| GET | /api/v1/workflows | Latest definitions |
| GET | /api/v1/workflows/{id} | Latest version |
| GET | /api/v1/workflows/{id}/versions | All versions, ascending |
| GET | /api/v1/workflows/{id}/versions/{version} | Exact version |

POST accepts application/json using WorkflowDefinition fields. Versions are
caller-assigned. .
Invalid IDs in request paths return 400; invalid definition IDs return 422.
Retry durations are integer nanoseconds. Lists are unpaginated JSON arrays;
unknown IDs return an empty version list. Unknown fields and trailing JSON
are rejected. Errors use {"error":{"code":"...","message":"..."}}.
Malformed JSON or version: 400; missing: 404; duplicate: 409; oversized: 413;
unsupported media type: 415; invalid definition: 422; internal failure: 500;
unready: 503. ServeMux canonical path redirects retain standard Go behavior.

| Environment variable | Default |
| --- | --- |
| PANDECTRUN_HTTP_ADDRESS | 127.0.0.1:8080 |
| PANDECTRUN_HTTP_READ_TIMEOUT | 10s |
| PANDECTRUN_HTTP_WRITE_TIMEOUT | 30s |
| PANDECTRUN_HTTP_IDLE_TIMEOUT | 60s |
| PANDECTRUN_SHUTDOWN_TIMEOUT | 30s |
| PANDECTRUN_HTTP_MAX_BODY_BYTES | 1048576 |

SIGINT and SIGTERM initiate graceful shutdown; expiration forces connection
closure. Readiness checks persistence connectivity with a two-second deadline.
PostgreSQL uses pool.Ping; memory checks context cancellation. Readiness does
not validate schema availability. Startup schema version validation is deferred. Execution endpoints,
authentication, TLS termination, pagination and durable execution ownership
are deferred.

## Future logging improvements

Replace standard text logging with structured logging using `log/slog`.
Include request IDs, HTTP methods, route patterns, response statuses and
errors where applicable. Distinguish expected client disconnects from server
failures and avoid logging sensitive request data.
