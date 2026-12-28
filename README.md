# GoFlow

GoFlow is a distributed workflow engine written in Go. It schedules dependent
tasks across workers and uses leases, retries and reconciliation to recover
interrupted work.

PostgreSQL stores workflow state and coordinates task ownership. Redis Streams
distributes tasks to workers.

## Measured Results

**All 44 interrupted tasks recovered.** Six runs with real worker processes
stopped by `SIGKILL`, 3,300 tasks in total:

| Workers die | Interrupted tasks | Lost | Duplicate database writes | Recovery p95 |
| --- | ---: | ---: | ---: | ---: |
| After receiving a message, before claiming the task | 16 | 0 | 0 | 7.5s |
| After claiming outbox events, before publishing them | 24 | 0 | 0 | 31.0s |
| While running, 2 of 4 workers | 4 | 0 | 0 | 5.8s |

A unique constraint blocked four repeated writes to the test database.
Each task produced one committed effect. These tests set `max_attempts` to 3.
The p95 values pool interrupted tasks across both runs of each scenario.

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

![Client, GoFlow API, PostgreSQL, Redis Streams and Go workers](docs/images/system-architecture.svg)

How a workflow runs, from the request to the result:

![Twelve steps from the client request, through task execution, to the finished workflow](docs/images/workflow-execution.svg)

How surviving workers handle interrupted work:

![Four points where a process can stop, how each is found and how the work continues](docs/images/crash-recovery.svg)

## Guarantees And Limits

| Guarantee | How |
| --- | --- |
| A queued task always has a message to publish | State change and outbox event share a transaction |
| Only one worker owns a task at a time | Conditional claim and lease in PostgreSQL |
| A late worker cannot overwrite a newer result | Completion checks the owner, attempt and lease |
| A task starts only after all its predecessors complete | Checked in the query that queues it |
| Surviving workers requeue expired tasks with attempts remaining | Leases, message reclaiming and reconciliation |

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

Needs Go 1.27.5, Docker Compose, `make`, `curl` and `jq`.

```sh
cp .env.example .env
docker compose up -d --wait postgres redis
make migrate   # empty database only
make api       # terminal 1
make worker    # terminal 2
```

If your database was created before migration 005, see
[Database migrations](docs/operations.md#database-migrations).

In a third terminal, create a workflow and run it:

```sh
(
  set -eu
  API=http://localhost:8081

  WORKFLOW_ID=$(curl -fsS -X POST "$API/workflows" \
    -H 'Content-Type: application/json' \
    -d '{"name":"demo"}' | jq -er '.id')

  curl -fsS -X POST "$API/workflows/$WORKFLOW_ID/tasks" \
    -H 'Content-Type: application/json' \
    -d '{"name":"hello","executor_type":"log","config":{"message":"hello from GoFlow"}}'

  RUN_ID=$(curl -fsS -X POST "$API/workflows/$WORKFLOW_ID/runs" \
    -H 'Content-Type: application/json' \
    -H 'Idempotency-Key: demo-run-1' \
    -d '{"input":{"source":"readme"}}' | jq -er '.id')

  curl -fsS "$API/workflows/$WORKFLOW_ID/runs/$RUN_ID"
)
```

Run the tests:

```sh
make check
```

Reproduce the results:

```sh
scripts/local_failure.sh       # 100 tasks per scenario
scripts/local_failure.sh 250   # 1,000 tasks per scenario
scripts/local_benchmark.sh     # about 15 minutes
```

## Project Structure

| Folder | Contents |
| --- | --- |
| `cmd/api`, `cmd/worker` | The two programs you run |
| `cmd/bench` | Benchmarks and crash tests |
| `cmd/recallify`, `cmd/incidentreport` | Example workflow, and a report on one run |
| `internal/workflow` | Workflow rules and PostgreSQL queries |
| `internal/scheduler`, `internal/queue` | Task queueing, outbox publishing and Redis Streams |
| `internal/worker` | Task execution, heartbeats and retries |
| `migrations` | Database schema |

Run `make hooks` once to enable the [pre-commit](https://pre-commit.com) checks.

## Documentation

- [Architecture](docs/architecture.md): database schema, state diagrams, DAG validation and API endpoints
- [Failure model](docs/failure-model.md): retries, leases and recovery
- [Operations](docs/operations.md): configuration, migrations, metrics and troubleshooting
- [Benchmarks](benchmarks/local/README.md) and [crash tests](benchmarks/local/failure-report.md)
- [Test strategy](docs/test-strategy.md)
- [Example workflow: Recallify](docs/recallify-workflow.md)
- [AI-assisted development](docs/ai-assisted-development.md)

Design decisions:

- [ADR-001: Separate workflow definitions from execution state](docs/adr/ADR-001-workflow-definitions-and-execution-runs.md)
- [ADR-002: Use Redis Streams for the task queue](docs/adr/ADR-002-redis-streams-task-queue.md)
- [ADR-003: Lease outbox claims and tag them with a token](docs/adr/ADR-003-outbox-leases-and-claim-tokens.md)
- [ADR-004: Reclaim pending messages](docs/adr/ADR-004-pending-message-reclaim.md)
- [ADR-005: Reconcile unfinished workflow runs](docs/adr/ADR-005-workflow-reconciliation.md)
