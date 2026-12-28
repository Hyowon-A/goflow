# AI-Assisted Development

GoFlow was built with AI assistants. This page explains what they did, how the
results were checked and where their suggestions were changed or rejected.

## What AI Did

- Wrote much of the code, tests, scripts and documentation.
- Reviewed designs for race conditions, missing constraints and failure cases.
- Generated the recovery work (outbox leases, message reclaiming and reconciliation)
  from a written plan. The project owner then reviewed its design records,
  [ADR-003](adr/ADR-003-outbox-leases-and-claim-tokens.md),
  [ADR-004](adr/ADR-004-pending-message-reclaim.md) and
  [ADR-005](adr/ADR-005-workflow-reconciliation.md).

## How It Was Checked

- **Tests** run against real PostgreSQL and Redis, locally and in CI.
- **Crash experiments** kill real worker processes and look for lost or duplicated
  work. On the older code, two of the three crash cases left tasks stuck, which shows
  that the tests detect the problem. See the [failure report](../benchmarks/local/failure-report.md).
- **Benchmarks** include their raw results and limits. See
  [Local benchmarks](../benchmarks/local/README.md).

## Suggestions Changed Or Rejected

| Suggestion | Decision | Why |
| --- | --- | --- |
| Keep retry information only on `task_runs` | Changed | Each failure would overwrite the last one, so `task_attempts` stores them separately |
| Use triggers to keep tasks inside their own workflow | Rejected | Composite foreign keys enforce the rule directly |
| Use `ON CONFLICT DO NOTHING` when queueing retries | Removed later | A task could be marked queued with no message to deliver it |
| Blame the transaction log for limited scaling | Rejected | Turning off `synchronous_commit` removed the waits but not the slowdown |

The original day-by-day log is in the Git history of this file.
