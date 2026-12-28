# Local Benchmarks

Benchmark results for GoFlow on one laptop. They compare configurations with each
other and are not production capacity figures. Raw results are in `results/`.

- [Throughput with separate worker processes](#throughput) (this page)
- [Failure report](failure-report.md): what happens when workers are killed
- [Older in-process benchmark](#older-in-process-benchmark)

## Throughput

Measured on 2026-12-28 at commit `94e6f15`. Medians of five runs of 1,000 workflows:

| Workers | Completed / submitted | Workflows/s | Range | p50 | p95 | p99 | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 5,000 / 5,000 | 11.1 | 10.7–11.6 | 1,436 ms | 1,494 ms | 1,513 ms | 1.00× |
| 2 | 5,000 / 5,000 | 21.1 | 20.3–21.6 | 749 ms | 818 ms | 850 ms | 1.91× |
| 4 | 5,000 / 5,000 | 39.8 | 39.0–40.3 | 392 ms | 429 ms | 439 ms | 3.60× |
| 8 | 5,000 / 5,000 | 70.7 | 69.9–72.4 | 215 ms | 243 ms | 263 ms | 6.39× |

"Range" is the slowest and fastest of the five runs. Throughput is completed
workflows divided by the time from first submission to last completion. Latency is
from submission to completion of each workflow.

Run it with:

```sh
scripts/local_benchmark.sh          # about 15 minutes
scripts/local_benchmark.sh 200 3    # shorter, less reliable
```

| Setting | Value |
| --- | --- |
| Workflow | `A -> B, C -> D`, each task sleeps for 10 ms |
| Load | 16 workflows in flight; a new one starts when one finishes |
| Warm-up | 100 workflows per configuration, not measured |
| Processes | One API and 1 to 8 workers, all started before the load |
| Database connections | Up to 4 per worker and 16 for the API (48 with 8 workers); the server allows 100 |
| Host | Apple M1 Pro, 10 cores, 16 GB; Docker limited to 10 CPUs and about 8 GB |
| Software | Go 1.27.5, PostgreSQL 17.12, Redis 8.12.2 |

### What limits scaling

Each worker runs one task at a time, so more workers means more throughput. The gain
shrinks because each task takes longer to process as workers are added:

| Workers | Time per task | Median task wait in the queue | Sessions waiting on the transaction log |
| ---: | ---: | ---: | ---: |
| 1 | 22.6 ms | 462 ms | 0.05 |
| 2 | 23.6 ms | 232 ms | 0.13 |
| 4 | 25.1 ms | 109 ms | 0.27 |
| 8 | 28.3 ms | 49 ms | 0.71 |

"Time per task" is worker time divided by tasks, including the 10 ms sleep.

- **Tasks were waiting in the queue** in every configuration, so workers had work to do.
- **Worker CPU is not the limit.** With 8 workers, each used about 10% of a core.
- **The transaction log is not the limit either.** Waits for it grew with the number
  of workers, which made it the obvious suspect. Turning off `synchronous_commit`
  for the benchmark's connections removed those waits but not the slowdown:

  | 8 workers, 3 runs each | Median workflows/s | Range |
  | --- | ---: | ---: |
  | `synchronous_commit` on | 68.0 | 58.0–71.5 |
  | `synchronous_commit` off | 70.9 | 70.5–71.7 |

**The remaining cause has not been identified.** More than half of each task's time is
spent outside the task itself, on database and Redis calls. Timing those calls one by
one would be the next step. CPU used by PostgreSQL was not measured.

## Older In-Process Benchmark

`scripts/local_scaling.sh` runs all workers inside one process and submits all
workflows at once. Its latency therefore includes a long wait in the queue, and its
**numbers cannot be compared with the table above.** The script stops PostgreSQL and
Redis when it exits.

| Scenario | Workers | Runs | Completed | Failed | p50 | p95 | Elapsed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| loadcheck | 1 | 50 | 50 | 0 | 2.44s | 2.58s | 2.93s |
| loadcheck | 3 | 50 | 50 | 0 | 1.08s | 1.11s | 1.51s |
| loadcheck | 5 | 50 | 50 | 0 | 0.84s | 0.89s | 1.10s |
| recallify fake | 1 | 10 | 10 | 0 | 0.60s | 0.60s | 0.72s |
| recallify fake | 3 | 10 | 10 | 0 | 0.23s | 0.25s | 0.53s |
| recallify fake | 5 | 10 | 10 | 0 | 0.15s | 0.17s | 0.35s |

## Adding Results

Commit JSON summaries from public fixtures and reports based on them. Do not commit
raw logs, secrets, private document text or answers generated from private material.
