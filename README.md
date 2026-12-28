# GoFlow

GoFlow is a distributed workflow engine written in Go. It runs tasks in dependency
order across many workers, and finishes the work even when workers crash.

PostgreSQL stores all state and decides which worker owns a task. Redis Streams
delivers the work.

## Measured Results

**No lost work when workers are killed.** Six runs with real worker processes
stopped by `SIGKILL`, 3,300 tasks in total:

| Workers die | Interrupted tasks | Lost | Duplicate database writes | Recovery p95 |
| --- | ---: | ---: | ---: | ---: |
| After receiving a message, before claiming the task | 16 | 0 | 0 | 7.5s |
| After claiming outbox events, before publishing them | 24 | 0 | 0 | 31.0s |
| While running, 2 of 4 workers | 4 | 0 | 0 | 5.8s |

Before the recovery work, the first two cases left 32 and 27 of 100 tasks stuck.
These runs use a 5 second worker lease; the default is 30 seconds. See the
[failure report](benchmarks/local/failure-report.md).

**Eight workers reach 6.4 times the throughput of one.** Each workflow has four tasks
(`A -> B, C -> D`) of about 10 ms. Values are medians of five runs of 1,000
workflows, with 16 in flight and separate worker processes on one laptop:

| Workers | Workflows/s | p50 | p95 | p99 | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 11.1 | 1,436 ms | 1,494 ms | 1,513 ms | 1.00× |
| 2 | 21.1 | 749 ms | 818 ms | 850 ms | 1.91× |
| 4 | 39.8 | 392 ms | 429 ms | 439 ms | 3.60× |
| 8 | 70.7 | 215 ms | 243 ms | 263 ms | 6.39× |

See [Local benchmarks](benchmarks/local/README.md) for the setup and what limits
scaling.

## How It Works

```mermaid
flowchart LR
    Client --> API[GoFlow API]
    API --> Postgres[(PostgreSQL)]
    Postgres --> Outbox[Task outbox]
    Outbox --> Redis[(Redis Streams)]
    Redis --> Workers[Worker pool]
    Workers --> Postgres
```

A task that runs normally:

```mermaid
flowchart TD
    Queue["Queue the task and insert its outbox event<br/>(one PostgreSQL transaction)"] --> Publish[Publish the event to Redis]
    Publish --> Receive[A worker receives the message]
    Receive --> Claim{"Claim in PostgreSQL:<br/>queued to running"}
    Claim -->|claimed| Execute[Execute and renew the lease]
    Claim -->|already running or finished| Ack
    Execute --> Save[Save the result]
    Save -->|retryable failure| Retry[Wait, then queue again]
    Retry --> Queue
    Save -->|completed| Next[Queue tasks that are now ready,<br/>or finish the workflow run]
    Next --> Ack[Acknowledge the message]
```

When a process dies, any running worker recovers what it left behind:

```mermaid
flowchart TD
    Crash[Process dies] --> A[Outbox event claimed,<br/>not published]
    Crash --> B[Message received,<br/>task not claimed]
    Crash --> C[Task running]
    Crash --> D[Task completed,<br/>next step missing]
    A --> A2[Claim expires,<br/>event is published again]
    B --> B2[Idle message is reclaimed<br/>with XAUTOCLAIM]
    C --> C2[Lease expires, task is queued again<br/>or dead-lettered]
    D --> D2[Reconciliation queues the next tasks<br/>or finishes the run]
```

## Guarantees And Limits

| Guarantee | How |
| --- | --- |
| A queued task always has a message to publish | State change and outbox event share a transaction |
| Only one worker owns a task at a time | Conditional claim and lease in PostgreSQL |
| A late worker cannot overwrite a newer result | Completion checks the owner, attempt and lease |
| A task starts only after all its predecessors complete | Checked in the query that queues it |
| Crashed work resumes while a worker is running | Leases, message reclaiming and reconciliation |

Limits:

- **Tasks run at least once, not exactly once.** A task interrupted by a crash can
  run again. In the tests a unique key blocked the second write. External APIs need
  their own idempotency key.
- **Losing Redis data is not covered.** Messages already marked `published` are not
  sent again.
- A crash uses up an attempt. With the default `max_attempts` of 1, a task whose
  worker dies during execution is dead-lettered.
- Redis messages, outbox events and idempotency keys are never cleaned up.
- Executors have no maximum run time, so a stuck executor holds its task.
- Results come from one laptop. They are not production capacity figures.

## Quick Start

Needs Go 1.27, Docker and `make`.

```sh
cp .env.example .env
docker compose up -d --wait postgres redis
make migrate   # empty database only
make api       # terminal 1
make worker    # terminal 2
```

If your database was created before migration 005, see
[Database migrations](docs/operations.md#database-migrations).

Then create a workflow and run it:

```sh
API=http://localhost:8081

curl -sS -X POST "$API/workflows" \
  -H 'Content-Type: application/json' \
  -d '{"name":"demo"}'

WORKFLOW_ID=<id from workflow response>

curl -sS -X POST "$API/workflows/$WORKFLOW_ID/tasks" \
  -H 'Content-Type: application/json' \
  -d '{"name":"hello","executor_type":"log","config":{"message":"hello from GoFlow"}}'

curl -sS -X POST "$API/workflows/$WORKFLOW_ID/runs" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-run-1' \
  -d '{"input":{"source":"readme"}}'

RUN_ID=<id from workflow run response>

curl -sS "$API/workflows/$WORKFLOW_ID/runs/$RUN_ID"
```

Run the tests:

```sh
make check
```

Reproduce the results:

```sh
scripts/local_failure.sh 250   # about 3 minutes
scripts/local_benchmark.sh     # about 15 minutes
```

## Database Schema

The initial PostgreSQL schema separates reusable workflow definitions from
runtime execution state.

![GoFlow database schema](docs/images/database-schema.png)

`workflow_runs` and `task_runs` store runtime inputs, outputs, statuses and
timestamps. `task_attempts` stores individual retry attempts so failures are not
overwritten by later retries. `task_outbox_events` stores durable Redis publish
work for queued task runs. Claimed task runs store `locked_by`,
`lease_expires_at` and `last_heartbeat_at` so crashed workers can be recovered.

Task retry policy is read from task `config.retry`:

```json
{
  "retry": {
    "max_attempts": 3,
    "initial_delay": "1s",
    "multiplier": 2
  }
}
```

All fields are optional. Missing retry policy means one attempt. Delays use Go
duration strings. Invalid retry config fails the current attempt before executor
execution so invalid tasks do not loop. A retry policy only permits retries; the
executor result must also mark the failure as retryable.

The schema uses named primary keys, unique constraints, check constraints and
composite foreign keys to prevent invalid cross-workflow dependencies and
mismatched task runs.

## Workflow DAG Validation

Workflow dependencies form a directed acyclic graph. Dependency edges point from
predecessor task to successor task.

```mermaid
flowchart LR
    extract --> transform --> load
```

GoFlow validates dependency graphs before accepting new dependency edges. The
graph builder tracks all task IDs, outgoing edges, in-degree counts, root tasks
and leaf tasks. Roots, leaves and successor lists are sorted for deterministic
output.

Cycle detection uses Kahn's algorithm. When creating a dependency, the
PostgreSQL repository locks the workflow row, loads tasks and existing
dependencies inside the same transaction, validates the proposed graph and only
then inserts the edge. Cyclic dependency requests return a stable
`dependency_cycle` API error.

Multiple roots, multiple leaves and disconnected components are valid.

## State Transition Automata

GoFlow keeps workflow-run, task-run and task-attempt lifecycles separate. The
state-machine implementation is in `internal/workflow/state_machine.go`.

Workflow run:

![Workflow run state automaton](docs/images/workflow-run-automaton.svg)

Task run:

![Task run state automaton](docs/images/task-run-automaton.svg)

Task attempt:

![Task attempt state automaton](docs/images/task-attempt-automaton.svg)

Terminal states have no outgoing transitions. Same-state transitions and
unknown states are rejected by the workflow package before persistence or worker
logic can depend on them.

Schema files:

- [Initial up migration](migrations/001_initial_schema.up.sql)
- [Initial down migration](migrations/001_initial_schema.down.sql)
- [Schema constraint tests](internal/database/schema_constraints_test.go)
- [ADR-001: Separate Workflow Definitions from Execution State](docs/adr/ADR-001-workflow-definitions-and-execution-runs.md)

## Project Structure

```text
cmd/
  api/
  bench/
  incidentreport/
  loadcheck/
  recallify/
  worker/

internal/
  config/
  database/
  fault/
  httpserver/
  metrics/
  queue/
  recallify/
  scheduler/
  testdb/
  worker/
  workflow/

benchmarks/
docs/
migrations/
scripts/
tests/
```

## Local Development

Install [pre-commit](https://pre-commit.com), then enable the hooks once per
clone:

```sh
make hooks
```

Run the local load check against PostgreSQL and Redis:

```sh
go run ./cmd/loadcheck -runs 10 -workers 2 -timeout 60s
```

The load check creates a diamond-shaped workflow, starts in-process workers and
prints workflow completions, failures, attempts, retries, dead letters and
outbox backlog. It uses a dedicated Redis stream based on `QUEUE_STREAM_NAME`
unless `-stream` is provided.

Run the deterministic Recallify workflow:

```sh
go run ./cmd/recallify -runs 2 -workers 2 -timeout 90s
```

Run the older in-process benchmark for loadcheck and Recallify:

```sh
scripts/local_scaling.sh
```

The script starts PostgreSQL and Redis with Docker Compose, runs loadcheck and
Recallify fake-mode workloads, writes JSON summaries under
`benchmarks/local/results/`, then **stops those services**. All results are in
[Local benchmarks](benchmarks/local/README.md).

Inspect a workflow run using PostgreSQL evidence plus optional Redis and API
metrics context:

```sh
go run ./cmd/incidentreport -run <workflow-run-id> \
  -metrics-url http://localhost:8081/metrics
```

## Configuration

The API loads configuration from the environment. During local development,
values can be provided through `.env`.

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `APP_ENV` | No | `development` | Runtime environment name. |
| `HTTP_PORT` | No | `8080` | API listen port. |
| `DATABASE_URL` | Yes | None | PostgreSQL connection string. |
| `REDIS_ADDR` | No | `localhost:6379` | Redis address used by the queue publisher and worker consumer. |
| `QUEUE_STREAM_NAME` | No | `goflow:tasks` | Redis stream used for task messages. |
| `WORKER_ID` | No | Generated | Worker consumer name used for Redis consumer groups and task-run claims. |
| `QUEUE_CONSUMER_GROUP` | No | `goflow-workers` | Redis consumer group used by workers. |
| `QUEUE_BLOCK_TIMEOUT` | No | `1s` | Blocking read timeout for worker Redis reads. |
| `WORKER_LEASE_DURATION` | No | `30s` | Time a worker owns a claimed task before it is recoverable. Also how long a message must be idle before another worker takes it over. |
| `WORKER_HEARTBEAT_INTERVAL` | No | `10s` | Interval for extending active task-run leases. Must be shorter than `WORKER_LEASE_DURATION`. |
| `WORKER_RECOVERY_INTERVAL` | No | `30s` | Interval for recovering expired leases and reconciling workflow runs. |
| `WORKER_METRICS_PORT` | No | Empty | Worker metrics listen port. Empty disables the worker metrics HTTP server. |

The provided `.env.example` points at the local Docker Compose PostgreSQL
instance on port `5433` and Redis on port `6379`. It also sets `HTTP_PORT=8081`,
which overrides the code default during local development.

## API Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/health` | Returns basic API liveness information. |
| `GET` | `/ready` | Checks whether the API can reach PostgreSQL. |
| `GET` | `/metrics` | Returns process-local Prometheus text metrics. |
| `POST` | `/workflows` | Creates a reusable workflow definition. |
| `POST` | `/workflows/{workflowID}/tasks` | Creates a task definition inside a workflow. |
| `POST` | `/workflows/{workflowID}/dependencies` | Creates a dependency between two tasks in a workflow. |
| `POST` | `/workflows/{workflowID}/runs` | Creates a workflow run and one pending task run per task. |
| `GET` | `/workflows/{workflowID}/runs/{workflowRunID}` | Gets workflow-run status, input and output. |
| `GET` | `/workflows/{workflowID}/runs/{workflowRunID}/task-runs` | Lists task runs for a workflow run. |
| `GET` | `/workflows/{workflowID}/runs/{workflowRunID}/task-runs/{taskRunID}/attempts` | Lists attempts and failure reasons for a task run. |
| `POST` | `/demos/recallify/runs` | Creates and queues a Recallify demo workflow against a supplied backend URL. |

API errors use a consistent JSON shape:

```json
{
  "error": "validation_error",
  "message": "request failed validation",
  "request_id": "request-id"
}
```

The API echoes `X-Request-ID` when provided and generates one when it is
missing. Request logs include method, path, status, duration and request ID.

Metrics are exposed by the API process:

```sh
curl -sS "$API/metrics" | rg 'goflow_outbox_pending|goflow_task_runs_running|goflow_worker_lease_recoveries_total'
```

When `WORKER_METRICS_PORT` is set, the worker exposes `GET /metrics` and
`GET /health` on that port.

Run local Prometheus and Grafana:

```sh
WORKER_METRICS_PORT=9091 make worker
make observability-up
```

Prometheus listens on `http://localhost:9090`. Grafana listens on
`http://localhost:3000` and provisions the `GoFlow Local` dashboard.

## Documentation

- [Architecture](docs/architecture.md)
- [Local benchmarks](benchmarks/local/README.md)
- [Failure report](benchmarks/local/failure-report.md)
- [Failure model](docs/failure-model.md)
- [Operations checks](docs/operations.md)
- [Recallify workflow](docs/recallify-workflow.md)
- [Test strategy](docs/test-strategy.md)
- [AI-assisted development](docs/ai-assisted-development.md)
- [ADR-001: Separate Workflow Definitions from Execution State](docs/adr/ADR-001-workflow-definitions-and-execution-runs.md)
- [ADR-002: Use Redis Streams for the Initial Task Queue](docs/adr/ADR-002-redis-streams-task-queue.md)
- [ADR-003: Lease Outbox Claims and Tag Them with a Token](docs/adr/ADR-003-outbox-leases-and-claim-tokens.md)
- [ADR-004: Reclaim Pending Messages, Let PostgreSQL Decide Who Runs the Task](docs/adr/ADR-004-pending-message-reclaim.md)
- [ADR-005: Reconcile Unfinished Workflow Runs from PostgreSQL](docs/adr/ADR-005-workflow-reconciliation.md)

## Development Principles

- PostgreSQL is the authoritative source of workflow state.
- Redis Streams carries task-delivery messages, not authoritative workflow state.
- Task delivery uses at-least-once semantics.
- Duplicate delivery must not create duplicate logical side effects.
- Failure handling must be observable and testable.
- Architectural decisions should be documented through ADRs.
