# ADR-004: Reclaim Pending Messages, Let PostgreSQL Decide Who Runs the Task

- **Status:** Accepted
- **Date:** 2026-12-28
- **Decision owners:** GoFlow project
- **Related components:** Redis consumer, worker service, task-run leases

## Context

`XREADGROUP` gives each new message to one consumer and keeps it in that
consumer's pending list until `XACK`. `XPENDING` shows that list. `XAUTOCLAIM`
moves messages that have been idle for long enough to another consumer.

A worker claims the task run in PostgreSQL only after receiving the message.

## Problem

- A worker that died between receiving and claiming left the task `queued` in
  PostgreSQL and its message pending for a consumer that no longer existed. Lease
  recovery only looks at `running` tasks, so nothing noticed.
- An idle message does not prove its worker is dead. A long task keeps its message
  pending the whole time, because workers acknowledge only at the end.
- Malformed messages were never acknowledged, so reclaiming would return them
  forever.

## Decision

- Before reading new messages, a worker calls `XAUTOCLAIM` for one message idle
  longer than `WORKER_LEASE_DURATION`. It follows the returned cursor until it
  finds a message or finishes the scan, and starts a new scan every half lease.
- **A reclaimed message gives no right to run the task.** It goes through the same
  conditional `queued` to `running` claim as any other message:

  | Task run | What happens |
  | --- | --- |
  | `queued` | The worker claims and runs it. |
  | `running` | The message is acknowledged. If the owner dies, lease recovery queues the task again with a new message. |
  | `completed`, `failed`, `dead_letter`, `retry_wait` | The message is acknowledged. A retry gets its own new message. |

- Malformed messages are logged and acknowledged. Unknown schema versions stay
  pending for a newer worker.
- Workers read one message at a time, so a slow task does not hold others back.
- New consumer groups start at `0`, so tasks published before the first worker
  starts are delivered. Existing groups keep their position.

First delivery and redelivery differ only in how the message arrives. Reclaimed
messages are counted in `goflow_worker_messages_reclaimed_total`, and messages
acknowledged without running in `goflow_worker_duplicate_messages_total`.

## Alternatives Considered

- **Treat an idle message as proof of a dead worker.** Would run long tasks twice.
- **Republish old `queued` tasks from PostgreSQL.** Cannot distinguish a lost
  message from a long queue, so it adds duplicates under load.
- **Reset the idle time on every heartbeat.** Avoids some harmless reclaims but
  adds a Redis call per heartbeat.

## Consequences

- A task received by a dying worker is delayed by up to about 1.5 leases, or longer
  if every surviving worker is busy with a long task.
- Consumer names must be unique per process. The generated default is.
- Entries for dead consumers stay in the group, and the stream is never trimmed.
- If Redis loses the stream, messages already marked `published` are not sent
  again.

## Validation

- `internal/queue/redis_streams_consumer_integration_test.go`: idle threshold,
  cursor handling, malformed messages and unknown versions, on real Redis.
- `cmd/worker/run_integration_test.go`: a worker takes over from one that died
  before claiming, and a task longer than several reclaim intervals runs once.
- `scripts/local_failure.sh`, scenario `after_receive`. See the
  [failure report](../../benchmarks/local/failure-report.md).

## AI-Assisted Review Record

The design and code were AI-generated from the project plan. "Accepted" and
"modified" describe what is in the code. The project owner has reviewed this ADR.

- **Accepted:** `XAUTOCLAIM` with cursor handling; reuse of the normal claim path.
- **Modified:** the idle limit reuses the worker lease instead of a new setting.
- **Rejected:** treating message ownership as task ownership.

## Final Decision Summary

Redis decides which worker looks at a message. PostgreSQL decides which worker
runs the task.
