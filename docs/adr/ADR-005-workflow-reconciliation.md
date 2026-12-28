# ADR-005: Reconcile Unfinished Workflow Runs from PostgreSQL

- **Status:** Accepted
- **Date:** 2026-12-28
- **Decision owners:** GoFlow project
- **Related components:** Scheduler, worker recovery loop, workflow repository

## Context

Several steps follow each other in separate transactions:

1. The API creates a workflow run, then queues its root tasks.
2. A worker completes a task, then finalizes the run or queues the next tasks.
3. Lease recovery dead-letters a task, then the run must be marked `failed`.

## Problem

A process that stopped between two steps left a run that could not continue. In
`A -> B, C -> D`, a crash right after A completed meant B and C were never queued.
Redelivering A's message did not help, because a completed task is only
acknowledged. The same gap existed for root tasks and for the final run status.

## Decision

Every `WORKER_RECOVERY_INTERVAL`, each worker lists up to 100 unfinished runs that
can progress now:

- at least one task run is `dead_letter`; or
- there is at least one task run and all are `completed`; or
- a `pending` task run has only `completed` predecessors, or none.

For each run it calls the existing `FinalizeWorkflowRun` first. Only if the run is
still unfinished does it call `QueueRunnableTaskRuns`, so a failed run does not
start more tasks. An error in one run does not stop the others.

**Preventing duplicates.** Several workers may reconcile the same run while normal
scheduling is also working on it. This is safe because both operations check state
as they change it:

- Queueing updates a task run only while it is `pending`, in the same transaction
  that inserts its outbox event. Only one caller can succeed.
- Finalizing changes a run only while it is unfinished, so metrics count it once.

There is no leader and no saved scan position.

## Alternatives Considered

- **One transaction for completing and queueing.** Closes one gap, but not root
  queueing or lease recovery, and makes the completion transaction longer.
- **Repair when a duplicate message arrives.** Depends on a redelivery that may not
  happen.
- **A single elected reconciler.** Less repeated work, but adds leader election to
  protect operations that are already safe.

## Consequences

- Lost steps are repaired within about one recovery interval of a worker running.
- Healthy runs can appear in the list for a moment. This costs a query and changes
  nothing.
- If 100 or more old runs keep failing to reconcile, newer ones wait behind them.
  A saved position would fix that if it ever happens.

## Validation

`internal/scheduler/reconcile_integration_test.go` runs three reconcile loops at
once for each case:

- crash before root queueing, after A completes, and before finalizing
- B done while C is running (D is not queued), then both done (D is queued once)
- B and C completing at the same time queue D once
- a dead-lettered task fails the run and queues nothing else

`cmd/worker/run_integration_test.go` checks that a run fails when crashes use up a
task's attempts.

## AI-Assisted Review Record

The design and code were AI-generated from the project plan. "Accepted" and
"modified" describe what is in the code. The project owner has reviewed this ADR.

- **Accepted:** the three conditions; reuse of the existing queue and finalize
  operations; no cursor.
- **Modified:** recovery metrics no longer count dead-lettered tasks as queued.
- **Rejected:** leader election and a separate reconciler process.

## Final Decision Summary

Workers regularly look for runs that should be moving and repeat the missing step
using operations that are safe to repeat.
