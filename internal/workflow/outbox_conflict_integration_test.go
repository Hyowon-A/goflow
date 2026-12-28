package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// A task run whose previous outbox event is still unpublished cannot get a new
// one. It must wait without blocking other task runs or being queued with no
// message on the way.

func TestQueueDueRetryTaskRunsSkipsUnpublishedEventAndQueuesTheRest(t *testing.T) {
	pool := workflowClaimTestPool(t)
	ctx := context.Background()
	repo := NewPostgresRepository(pool)
	blocked := seedRetryQueueTaskRuns(t, pool)
	free := seedRetryQueueTaskRuns(t, pool)
	insertPublishingEvent(t, pool, blocked.workflowID, blocked.workflowRunID, blocked.dueTaskID, blocked.dueTaskRunID)

	queued, err := repo.QueueDueRetryTaskRuns(ctx, blocked.now)
	if err != nil {
		t.Fatalf("one conflicting retry must not fail the batch: %v", err)
	}
	if len(queued) != 1 || queued[0].ID != free.dueTaskRunID {
		t.Fatalf("expected only the unblocked retry, got %#v", queued)
	}
	if got := loadTaskRunClaimState(t, pool, blocked.dueTaskRunID).status; got != TaskRunStatusRetryWait {
		t.Fatalf("expected blocked retry to stay retry_wait, got %q", got)
	}

	publishEvents(t, pool, blocked.dueTaskRunID)
	queued, err = repo.QueueDueRetryTaskRuns(ctx, blocked.now)
	if err != nil {
		t.Fatalf("queue retry after publish: %v", err)
	}
	if len(queued) != 1 || queued[0].ID != blocked.dueTaskRunID {
		t.Fatalf("expected retry to queue once its event was published, got %#v", queued)
	}
}

func TestRecoverExpiredRunningTaskRunsWaitsForUnpublishedEvent(t *testing.T) {
	pool := workflowClaimTestPool(t)
	ctx := context.Background()
	repo := NewPostgresRepository(pool)
	fixture := seedLeasedRunningTaskRun(t, pool, 1, 2, time.Now().Add(-time.Minute))
	insertPublishingEvent(t, pool, fixture.workflowID, fixture.workflowRunID, fixture.taskID, fixture.taskRunID)

	recovered, err := repo.RecoverExpiredRunningTaskRuns(ctx)
	if err != nil {
		t.Fatalf("recover expired task runs: %v", err)
	}
	if len(recovered) != 0 {
		t.Fatalf("expected recovery to wait for the unpublished event, got %#v", recovered)
	}

	publishEvents(t, pool, fixture.taskRunID)
	recovered, err = repo.RecoverExpiredRunningTaskRuns(ctx)
	if err != nil {
		t.Fatalf("recover after publish: %v", err)
	}
	assertQueuedWithPendingEvent(t, pool, requireRecoveredTaskRun(t, recovered, fixture.taskRunID))
}

func insertPublishingEvent(t *testing.T, pool *pgxpool.Pool, workflowID, workflowRunID, taskID, taskRunID string) {
	t.Helper()
	insertPendingTaskOutboxEvent(t, pool, workflowID, workflowRunID, taskID, taskRunID)
	if _, err := pool.Exec(context.Background(), `UPDATE task_outbox_events SET status = 'publishing' WHERE task_run_id = $1`, taskRunID); err != nil {
		t.Fatalf("mark outbox event publishing: %v", err)
	}
}

func publishEvents(t *testing.T, pool *pgxpool.Pool, taskRunID string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `
		UPDATE task_outbox_events SET status = 'published', redis_message_id = '1-0', published_at = now()
		WHERE task_run_id = $1
	`, taskRunID); err != nil {
		t.Fatalf("publish outbox events: %v", err)
	}
}

func assertQueuedWithPendingEvent(t *testing.T, pool *pgxpool.Pool, taskRun TaskRun) {
	t.Helper()
	var pending int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*) FROM task_outbox_events WHERE task_run_id = $1 AND status = 'pending'
	`, taskRun.ID).Scan(&pending); err != nil {
		t.Fatalf("count pending events: %v", err)
	}
	if taskRun.Status != TaskRunStatusQueued || pending != 1 {
		t.Fatalf("expected a queued task run with one pending event, got %q with %d", taskRun.Status, pending)
	}
}
