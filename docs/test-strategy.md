# GoFlow Test Strategy

## Purpose

GoFlow tests should prove durable workflow behavior against the same boundaries
the production system uses: HTTP handlers, service logic, PostgreSQL constraints
and Redis-backed worker execution.

## Current Test Layers

### Unit and handler tests

Handler tests cover API behavior that does not require a real database, such as
health checks, readiness checks, JSON decoding, request IDs and structured
logging. Metrics tests cover the in-process registry, Prometheus text rendering,
gauge evaluation and the `GET /metrics` handler.

Workflow unit tests cover pure graph behavior without PostgreSQL. They prove
adjacency-list construction, in-degree counts, deterministic roots and leaves,
valid single-task, linear, fan-out, fan-in, diamond and disconnected graphs, and
cycle rejection.

### PostgreSQL integration tests

Database tests run against real PostgreSQL. They prove schema constraints such
as unique task names within a workflow, duplicate dependency prevention,
same-workflow foreign keys, timestamp checks and attempt-number checks.

Workflow API integration tests also run against PostgreSQL. They verify that the
HTTP API, workflow service and repository work together correctly.

### Redis queue and worker tests

Queue unit tests cover configuration validation, task message validation and
deterministic message field serialization. Consumer-side tests also cover
parsing Redis field maps into `TaskMessage`, unsupported schema versions,
missing required fields, generated consumer names and no-message behavior.

Redis Streams integration tests run against real Redis when it is available at
the configured local address. They publish task messages through the
`RedisStreamPublisher`, read the stream back, create consumer groups, consume
messages through `RedisStreamConsumer`, and verify:

- a Redis stream message ID is returned
- each message is appended instead of overwritten
- stream payload fields match the task message schema
- consumer group creation is idempotent
- one new message is delivered to one consumer in a group
- acknowledged messages leave the Redis pending entries list
- tests skip clearly when Redis is not running

Worker service tests use fakes for Redis and PostgreSQL boundaries. They prove
that one worker step receives a message, claims the referenced task run, loads
execution data, creates a task attempt, runs the executor, completes the
attempt and task run, and acknowledges only after completion is persisted. They
also verify duplicate queue messages for already-owned or terminal task runs
are acknowledged without creating another attempt and emit structured duplicate
message logs. The acknowledgement tests assert the ordering explicitly:
PostgreSQL completion first, successor scheduling second, Redis ack last.
Lease tests verify claim-time lease fields, heartbeat extension, lost-lease
cancellation and no acknowledgement when late completion is rejected.

Worker executor tests cover the built-in `sleep`, `log` and `random_fail`
executors. Worker service integration tests use PostgreSQL with fake queue
messages to verify successful and failed execution paths end in durable task
state, including retry attempt creation, exhausted retries, permanent unknown
executor failures and invalid retry policy failures.

Scheduler tests use fake publishers for publish coordination and PostgreSQL
integration tests for runnable-task selection. A worker/scheduler integration
test runs an `A -> B, C -> D` workflow with real PostgreSQL and an in-memory
queue to prove fan-out and fan-in progress without requiring Redis. Scheduler
tests also verify no-op scheduling logs when no task runs changed state and
that due retry scheduling dispatches through the same outbox path. Outbox tests cover transactional outbox row
creation, concurrent claiming, publish failure retry visibility, and
crash-before-publish recovery with a fake publisher.
Expired-lease recovery tests cover requeueing with attempts remaining,
dead-lettering exhausted task runs, failing the open attempt with
`lease_expired`, concurrent recovery loops with `SKIP LOCKED`, outbox creation
for recovered queued work, and claiming recovered tasks by a different worker.
Reconciliation tests run three recovery loops at once for each crash point in a
diamond workflow.

Worker process tests in `cmd/worker` run the real worker loop with PostgreSQL and
Redis, and never call the scheduler themselves. They cover automatic retries,
scheduling during a long task, taking over from a worker that died before claiming,
and failing a run whose attempts were used up by crashes.

`cmd/bench` is not part of `go test`. It starts the real API and worker binaries;
`scripts/local_failure.sh` uses it to kill workers and `scripts/local_benchmark.sh`
to measure throughput. Crash points exist only in builds with the `faultinject` tag.

Load-check tests cover flag validation, summary rendering and invariant checks
without requiring PostgreSQL or Redis.

`internal/recallify` tests cover input normalization, text limits, HTTP
generation failure classification, MCQ structure validation, deterministic
merge output, callback payload safety and the shared workflow template. Command
tests cover executor registration and local summary invariants. PostgreSQL
integration tests prove root workflow input, predecessor output propagation and
final workflow output.

Incident-report tests use a small evidence-source fake and in-memory HTTP
transport. They prove that failed task reasons and backlog evidence appear in
the report, completed runs do not produce fake incidents, missing runs return a
clear error, and only GoFlow metric samples are included. PostgreSQL and Redis
connectivity remain runtime checks rather than unit-test requirements.

## Current Coverage

- `GET /health`
- `GET /ready`
- `GET /metrics`
- Metrics contract, registry rendering, gauge evaluation and gauge error
  handling
- `POST /workflows`
- `POST /workflows/{workflowID}/tasks`
- `POST /workflows/{workflowID}/dependencies`
- `POST /workflows/{workflowID}/runs`
- `GET /workflows/{workflowID}/runs/{workflowRunID}`
- `GET /workflows/{workflowID}/runs/{workflowRunID}/task-runs`
- `GET /workflows/{workflowID}/runs/{workflowRunID}/task-runs/{taskRunID}/attempts`
- Invalid JSON bodies
- Missing required fields
- Invalid UUID path parameters
- Unknown workflows
- Invalid task references
- Duplicate task names
- Duplicate dependencies
- Workflow graph construction
- Deterministic graph root and leaf ordering
- Dependency cycle rejection
- Disconnected workflow graph components
- Dependency cycle API error mapping
- Empty workflow runs
- Request ID response headers and error bodies
- Structured request logging
- Workflow-run idempotency key replay and conflict behavior
- Idempotency replay and conflict logging
- Transactional workflow-run creation with pending task runs
- Transactional dependency creation with graph validation before insert
- Queue configuration defaults and validation
- Task queue message schema validation
- Task queue parsing with the same small Redis message schema after outbox
  changes
- Redis Streams publisher integration with real Redis when available
- Redis Streams consumer group setup and acknowledgement behavior
- Conditional task-run claiming from `queued` to `running`
- Task-run lease fields on claim and heartbeat extension
- Task-run execution loading
- Task-attempt creation and completion
- Late worker completion rejection after lease recovery
- Retry policy parsing and retry decision logic
- Retry-wait persistence with `next_retry_at`
- Due retry queueing through transactional outbox rows
- Retry execution as attempt 2 and later
- Exhausted, non-retryable and invalid-policy retry failure cases
- Permanent failures moving task runs to `dead_letter`
- Workflow-run finalization to `completed` or `failed`
- Workflow-run, task-run and task-attempt inspection APIs
- Built-in worker executors
- Worker receive, claim, execute, complete and acknowledgement coordination
- Worker heartbeat lost-lease handling
- Duplicate queue-message acknowledgement and logging
- Scheduler queueing for runnable task runs
- Transactional task outbox row creation and dispatcher recovery
- Fan-out and fan-in DAG scheduling
- Duplicate scheduler calls do not queue the same task run twice
- Scheduler no-op logging when no runnable task runs changed state
- Expired running task-run recovery and recovered-task outbox dispatch
- Workflow, scheduler, outbox and worker metrics counters
- Repository-backed gauges for pending outbox events, running task runs and
  expired leases
- Payload-safe structured logs for duplicate and failure paths
- Local load-check summary and invariant logic
- Recallify workflow input, generation, validation, merge, callback and summary
- Incident report evidence rendering, missing-run handling and metrics filtering

## Validation Commands

Run the full test suite:

```sh
go test ./...
```

Run the HTTP API tests:

```sh
go test ./internal/httpserver -v
```

Run the metrics tests:

```sh
go test ./internal/metrics -v
```

Run the database constraint tests:

```sh
go test ./internal/database -v
```

Run the workflow graph and state-machine tests:

```sh
go test ./internal/workflow -v
```

Run the queue tests:

```sh
go test ./internal/queue -v
```

Run the worker service tests:

```sh
go test ./internal/worker -v
```

Run the load-check unit tests:

```sh
go test ./cmd/loadcheck -v
```

Run the Recallify and incident-report command tests:

```sh
go test ./internal/recallify ./cmd/recallify ./cmd/incidentreport -v
```

Run the retry-focused packages:

```sh
go test ./internal/workflow ./internal/worker ./internal/scheduler -v
```

Each package that needs PostgreSQL creates its own `goflow_test_*` database from
`migrations/` (see `internal/testdb`), so packages can run in parallel and the
development database is not touched. These tests skip when PostgreSQL is not
running. Start it with:

```sh
make postgres-up
```

Redis queue integration tests run when Redis is available. Start it with:

```sh
make redis-up
```

If Redis is not running, Redis integration tests skip with a clear message.

Manual Redis pending-entry validation can be run against local Docker services:

```sh
make postgres-up
make redis-up
```

Use a dedicated stream such as `goflow:tasks:validation`, start `cmd/worker`
with `QUEUE_STREAM_NAME` pointing to that stream, publish one executable
message and one message whose `task_run_id` is not claimable, then inspect:

```sh
docker compose exec redis redis-cli XINFO GROUPS goflow:tasks:validation
docker compose exec redis redis-cli XPENDING goflow:tasks:validation goflow-workers
```

The executable message should be acknowledged after the task run reaches a
terminal state; the failed-claim message should remain pending.

Manual failure-injection checks for Redis outages, stopped workers, duplicate
Redis delivery and retry exhaustion are documented in
[Operations checks](operations.md). Those scenarios are kept manual when they
depend on stopping local services or timing worker processes; deterministic
pieces are covered by the repository, scheduler, queue and worker tests above.

Inspection queries for PostgreSQL, Redis and `/metrics` are also documented in
[Operations checks](operations.md).

## Testing Principles

- Prefer real PostgreSQL for schema and repository behavior.
- Keep HTTP tests focused on observable API contracts.
- Use transactions, cleanup helpers or isolated test data to avoid test
  interference.
- Prove failure cases, not only successful paths.
- Add broader integration tests when a change crosses handler, service and
  repository boundaries.
- Keep pure graph tests independent of PostgreSQL so scheduling logic can evolve
  without database setup.
- Use PostgreSQL-backed API integration tests for dependency behavior that
  depends on transactions, locks or database constraints.
- Keep queue message serialization tests independent of Redis.
- Use real Redis for publisher behavior so the tests prove the `XADD` boundary.
- Use real Redis for consumer-group behavior so the tests prove `XREADGROUP`
  and `XACK` semantics.
- Keep worker service tests independent of Redis and PostgreSQL by testing the
  coordination contract with fakes.
