# ADR-003: Lease Outbox Claims and Tag Them with a Token

- **Status:** Accepted
- **Date:** 2026-12-28
- **Decision owners:** GoFlow project
- **Related components:** `task_outbox_events`, outbox dispatcher, scheduler, migration 005

## Context

Queueing a task run and inserting its outbox event happen in one PostgreSQL
transaction. A dispatcher then claims the event (`pending` to `publishing`),
sends it to Redis with `XADD`, and marks it `published`.

PostgreSQL and Redis share no transaction, so the dispatcher can stop between
any two of those steps.

## Problem

- A dispatcher that stopped after claiming left the event `publishing` forever.
  No other dispatcher would pick it up, so the task never ran.
- Making old claims available again is not enough. The first dispatcher may only
  be slow, and its late result could overwrite the state of the newer claim.
- Shutdown cancels the context, so the result of a publish that had already
  happened could go unrecorded.

## Decision

- Migration 005 adds `lease_expires_at` and `claim_token`. A claim takes
  `pending` events and `publishing` events whose lease has expired or is `NULL`,
  using `FOR UPDATE SKIP LOCKED`. It sets a 30 second lease and a new token.
- Recording success or failure requires the current token. If no row matches, the
  dispatcher has lost the claim (`ErrTaskOutboxClaimLost`). It logs this and
  continues with the batch.
- Results are recorded with a context that ignores shutdown and has its own
  2 second timeout. If that also fails, the lease expires and recovery takes over.
- Retry queueing and lease recovery skip a task run that still has an unpublished
  event. The earlier `ON CONFLICT DO NOTHING` could mark a task `queued` without
  any message for it.

**The same event can be published twice.** If the dispatcher stops after `XADD`
and before `published` is recorded, the event is sent again. The PostgreSQL
claim on the task run makes the second message harmless (ADR-004).

## Alternatives Considered

- **Lease without a token.** Simpler, but a slow dispatcher could overwrite a
  newer claim.
- **Hold the row lock during `XADD`.** Needs no lease, but keeps a transaction and
  connection open during a network call.
- **Change data capture.** Removes the dispatcher, but adds infrastructure this
  project does not need.

## Consequences

- An event stranded by a crash is delayed by up to 30 seconds plus one dispatch
  interval.
- Consumers must accept duplicate messages.
- The lease length is a constant. A batch that takes longer than 30 seconds to
  publish can be published twice.

## Validation

- `internal/workflow/outbox_lease_integration_test.go`: expired claims, active
  claims, concurrent claims and late results from a previous owner.
- `internal/scheduler/outbox_recovery_integration_test.go`: crashes before and
  after `XADD`, Redis failure and shutdown during a dispatch.
- `scripts/local_failure.sh`, scenario `after_outbox_claim`: real workers killed
  after claiming. See the [failure report](../../benchmarks/local/failure-report.md).

## AI-Assisted Review Record

The design and code were AI-generated from the project plan. "Accepted" and
"modified" describe what is in the code. The project owner has reviewed this ADR.

- **Accepted:** lease plus token; a separate short timeout for recording results.
- **Modified:** lease configuration was reduced to one constant, because nothing
  needs to change it.
- **Rejected:** `ON CONFLICT DO NOTHING`, which could strand a queued task.

## Final Decision Summary

Outbox claims expire, and only the current claim can record a result. Delivery to
Redis is at least once.
