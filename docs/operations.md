# GoFlow Operations Checks

This page collects local failure-injection checks and inspection queries for
PostgreSQL, Redis and the metrics endpoint.

Run these commands from the repository root. They assume the Docker Compose
services and local `.env.example` defaults: PostgreSQL on port `5433`, Redis on
port `6379`, API on port `8081`, stream `goflow:tasks` and consumer group
`goflow-workers`.

## Configuration

The API and workers load configuration from the environment or a local `.env` file.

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

## Workflow Incident Report

Use the incident-report command when a workflow run is stuck or failed:

```sh
go run ./cmd/incidentreport -run <workflow-run-id>
```

Add the API metrics endpoint when it is available:

```sh
go run ./cmd/incidentreport -run <workflow-run-id> \
  -metrics-url http://localhost:8081/metrics
```

The report reads the workflow status, failed and dead-letter task runs, latest
attempt failure reasons and run-scoped pending outbox count from PostgreSQL. It
also reports pending entries for the configured Redis stream and consumer group
and includes GoFlow metric samples when `-metrics-url` is set. Redis or metrics
failures are shown as unavailable without hiding the PostgreSQL evidence.

Recommendations cite the observed task status, failure reason or backlog count.
A completed run with no failed tasks produces no incident recommendation. The
command does not call an LLM and does not inspect workflow input or output
payloads.

## Database Migrations

There is no migration tool. `make migrate` applies every `migrations/*.up.sql` file
to an empty database. A database created before migration 005 needs that file before the current
API or worker can use it:

```sh
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U goflow -d goflow \
  < migrations/005_task_outbox_lease.up.sql
```

## Failure Injection

`scripts/local_failure.sh` kills real worker processes and checks that every task
still finishes. It uses its own database and Redis stream. Results are in the
[failure report](../benchmarks/local/failure-report.md).

The checks below are manual because they stop local services or require timing
around worker processes.

### Redis Unavailable During Outbox Dispatch

Start PostgreSQL and the API, but leave Redis stopped:

```sh
make postgres-up
docker compose stop redis
make api
```

In another terminal, create and run a workflow through the API. The scheduler
commits queued task runs and the outbox dispatcher records publish failures
when Redis is unavailable.

Inspect pending outbox rows:

```sh
docker compose exec postgres psql -U goflow -d goflow -c \
  "SELECT status, count(*) FROM task_outbox_events GROUP BY status ORDER BY status;"
```

If the API is exposing metrics, confirm the pending gauge is non-zero:

```sh
curl -sS http://localhost:8081/metrics | rg 'goflow_outbox_pending'
```

Restart Redis and a worker, then confirm the backlog drains:

```sh
make redis-up
make worker
```

Re-run the outbox status query. `pending` should fall to `0` after the worker
process dispatches the backlog.

### Worker Stopped During Task Execution

Create a workflow with one long `sleep` task, for example with
`{"duration":"60s"}`, and start one run. Start the worker, wait until the task
run is `running`, then stop the worker process.

Wait longer than `WORKER_LEASE_DURATION`, then restart the worker. The worker
recovery loop should find the expired lease and either requeue the task run or
move it to `dead_letter` if attempts are exhausted.

Inspect expired running leases while the worker is stopped:

```sh
docker compose exec postgres psql -U goflow -d goflow -c \
  "SELECT id, workflow_run_id, task_id, locked_by, lease_expires_at FROM task_runs WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= now() ORDER BY lease_expires_at, id;"
```

After restart, confirm the row is no longer an expired running lease and inspect
the final state:

```sh
docker compose exec postgres psql -U goflow -d goflow -c \
  "SELECT status, count(*) FROM task_runs GROUP BY status ORDER BY status;"
```

### Duplicate Redis Message Delivery

Create and start a workflow run, then copy one task message from Redis or from
the corresponding task run IDs. Publish a second message with the same logical
IDs:

```sh
docker compose exec redis redis-cli XADD goflow:tasks '*' \
  schema_version 1 \
  workflow_id '<workflow_id>' \
  workflow_run_id '<workflow_run_id>' \
  task_id '<task_id>' \
  task_run_id '<task_run_id>'
```

Run the worker. If the task run is already `running`, `completed`, `failed` or
`dead_letter`, the duplicate message should be acknowledged without creating a
new attempt.

Inspect the attempts for the task run:

```sh
docker compose exec postgres psql -U goflow -d goflow -c \
  "SELECT ta.task_run_id, ta.attempt_number, ta.status, ta.failure_reason FROM task_attempts ta JOIN task_runs tr ON tr.id = ta.task_run_id WHERE tr.workflow_run_id = '<workflow_run_id>' ORDER BY ta.task_run_id, ta.attempt_number;"
```

### Retry Exhaustion

Create a `random_fail` task with forced failure and a retry policy:

```json
{
  "name": "always_fail",
  "executor_type": "random_fail",
  "config": {
    "failure_probability": 1,
    "retry": {
      "max_attempts": 2,
      "initial_delay": "1s",
      "multiplier": 1
    }
  }
}
```

Create a workflow run and run the worker long enough for the first failure,
retry queueing and second failure. The task run should end in `dead_letter`,
and the workflow run should finalize as `failed`.

Inspect recent dead-letter rows:

```sh
docker compose exec postgres psql -U goflow -d goflow -c \
  "SELECT workflow_run_id, task_id, id, attempt_count FROM task_runs WHERE status = 'dead_letter' ORDER BY completed_at DESC NULLS LAST, id LIMIT 20;"
```

## Inspection Queries

### PostgreSQL

Outbox status counts:

```sql
SELECT status, count(*)
FROM task_outbox_events
GROUP BY status
ORDER BY status;
```

Outbox claims held by a stopped dispatcher:

```sql
SELECT id, task_run_id, attempt_count, lease_expires_at
FROM task_outbox_events
WHERE status = 'publishing'
  AND (lease_expires_at IS NULL OR lease_expires_at <= now())
ORDER BY created_at, id;
```

Expired running leases:

```sql
SELECT id, workflow_run_id, task_id, locked_by, lease_expires_at
FROM task_runs
WHERE status = 'running'
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at <= now()
ORDER BY lease_expires_at, id;
```

Recent dead-letter task runs:

```sql
SELECT workflow_run_id, task_id, id, attempt_count
FROM task_runs
WHERE status = 'dead_letter'
ORDER BY completed_at DESC NULLS LAST, id
LIMIT 20;
```

Task attempts for one workflow run:

```sql
SELECT ta.task_run_id, ta.attempt_number, ta.status, ta.failure_reason
FROM task_attempts ta
JOIN task_runs tr ON tr.id = ta.task_run_id
WHERE tr.workflow_run_id = '<workflow_run_id>'
ORDER BY ta.task_run_id, ta.attempt_number;
```

### Redis

Stream length:

```sh
docker compose exec redis redis-cli XLEN goflow:tasks
```

Consumer groups:

```sh
docker compose exec redis redis-cli XINFO GROUPS goflow:tasks
```

Pending entries for the worker group:

```sh
docker compose exec redis redis-cli XPENDING goflow:tasks goflow-workers
```

### Metrics

Full Prometheus text output:

```sh
curl -sS http://localhost:8081/metrics
```

Selected operational metrics:

```sh
curl -sS http://localhost:8081/metrics | rg 'goflow_outbox_pending|goflow_worker_lease_recoveries_total'
```

### Prometheus And Grafana

The worker exposes `GET /metrics` and `GET /health` when `WORKER_METRICS_PORT` is set:

```sh
WORKER_METRICS_PORT=9091 make worker
make observability-up
```

Prometheus listens on `http://localhost:9090`. Grafana listens on
`http://localhost:3000` and provisions the `GoFlow Local` dashboard.
