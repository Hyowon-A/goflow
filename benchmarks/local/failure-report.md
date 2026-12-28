# Failure Report

What happens to submitted work when worker processes are killed. All numbers come
from the JSON files in [`results/`](results/).

## Results

Measured on 2026-12-28 at commit `a99a6b1`.

| Scenario | Tasks | Workers killed | Interrupted tasks | Lost | Unfinished | Duplicate writes | Recovery p50 | Recovery p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `after_receive` | 100 | 8 of 12 | 8 | 0 | 0 | 0 | 5.82s | 5.86s |
| `after_receive` | 1,000 | 8 of 12 | 8 | 0 | 0 | 0 | 7.51s | 7.55s |
| `after_outbox_claim` | 100 | 4 of 8 | 10 | 0 | 0 | 0 | 30.96s | 30.98s |
| `after_outbox_claim` | 1,000 | 4 of 8 | 14 | 0 | 0 | 0 | 30.95s | 31.03s |
| `kill_workers` | 100 | 2 of 4 | 2 | 0 | 0 | 0 | 5.84s | 5.84s |
| `kill_workers` | 1,000 | 2 of 4 | 2 | 0 | 0 | 0 | 5.65s | 5.66s |

Across the six runs, all 3,300 tasks completed, including the 44 interrupted ones.
No Redis message was left pending.

These are small samples: only tasks held by a killed worker count as interrupted.
With so few values, p95 is close to the maximum. The JSON files keep every value.

### Before the recovery work

The same scenarios on commit `3796fc4`, with only the crash points and the test
executor added. Each run had 100 tasks and was observed for at most 50 seconds.

| Scenario | Completed | Unfinished | Messages left pending |
| --- | ---: | ---: | ---: |
| `after_receive` | 68 | 32 | 8 |
| `after_outbox_claim` | 73 | 27 | 4 |
| `kill_workers` | 100 | 0 | 2 |

The older code already recovered workers killed during execution. It could not
recover the other two cases, and it left messages pending in all three.

## Scenarios

| Scenario | Where the worker dies | What recovers the work |
| --- | --- | --- |
| `after_receive` | After reading a Redis message, before claiming the task in PostgreSQL | Another worker reclaims the idle message |
| `after_outbox_claim` | After claiming outbox events, before sending them to Redis | The claim expires and another worker publishes the events |
| `kill_workers` | At any point, once 30% of tasks are done | Lease recovery, plus the two above if needed |

Processes die with `SIGKILL`, so they cannot clean up.

## Why Recovery Takes This Long

Recovery time runs from the crash until the interrupted task completes. It is mostly
waiting for a timeout that proves the worker is gone:

- `after_receive`: the message must be idle for the 5 second worker lease, and
  workers look for idle messages every 2.5 seconds. This gives 5 to 7.5 seconds.
- `after_outbox_claim`: outbox claims last 30 seconds.
- `kill_workers`: the 5 second lease, then a recovery check every second.

The experiments use shorter worker timeouts than the defaults (5 instead of 30
seconds), so **recovery with default settings is slower.**

## Repeated Work

The test executor records every execution, then inserts one row per task run into a
table with a unique key.

| Measure | `kill_workers`, 100 tasks | `kill_workers`, 1,000 tasks |
| --- | ---: | ---: |
| Tasks | 100 | 1,000 |
| Executions | 102 | 1,002 |
| Repeated writes blocked by the unique key | 2 | 2 |
| Duplicate writes | 0 | 0 |

The two interrupted tasks **did run twice**. The unique key, not GoFlow, kept the
second run from writing again. An executor calling an external API needs its own
idempotency key.

In the other two scenarios the worker died before execution, so nothing ran twice.

## Running It

```sh
scripts/local_failure.sh       # 25 workflow runs, 100 tasks per scenario
scripts/local_failure.sh 250   # 1,000 tasks per scenario
```

The script starts PostgreSQL and Redis if needed and leaves them running. It uses
its own database (`goflow_test_bench`) and Redis stream, and exits with an error if
any task is lost, unfinished, dead-lettered or completed twice.

| Setting | Value |
| --- | --- |
| Workflow | `A -> B, C -> D`, `max_attempts` 3, checked in the database |
| Workflows in flight | 16 |
| Time per task | 20 ms; 200 ms for `kill_workers` |
| Worker lease / heartbeat / recovery interval | 5s / 1s / 1s |
| Outbox claim lease | 30s |
| Host | Apple M1 Pro, 10 cores, 16 GB; Docker limited to 10 CPUs and about 8 GB |
| PostgreSQL | 17.12 |

The tool starts the real `api` and `worker` binaries and submits work over HTTP. It
never calls the scheduler. Crash points are compiled in only with the
`faultinject` build tag.

## Limits

- One machine and one run of each configuration.
- Some workers always survive. With none running, nothing recovers until one starts.
- Redis and PostgreSQL stay up. Losing the Redis stream is not covered: messages
  already marked `published` would not be sent again.
- Crashes between completing a task and queueing the next one are covered by
  integration tests (`internal/scheduler/reconcile_integration_test.go`), not here.
