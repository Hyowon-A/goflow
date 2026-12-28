package scheduler

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Hyowon-A/goflow/internal/queue"
	"github.com/Hyowon-A/goflow/internal/testdb"
	"github.com/Hyowon-A/goflow/internal/workflow"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	schedulerOutboxPoolOnce sync.Once
	schedulerOutboxShared   *pgxpool.Pool
	schedulerOutboxPoolErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if schedulerOutboxShared != nil {
		schedulerOutboxShared.Close()
	}
	os.Exit(code)
}

func TestOutboxDispatcherRecoversQueuedRowsAfterCrash(t *testing.T) {
	pool := schedulerOutboxTestPool(t)
	fixture := seedSchedulerOutboxRoots(t, pool, 2)
	repo := workflow.NewPostgresRepository(pool)

	queued, err := repo.QueueRunnableTaskRuns(context.Background(), fixture.workflowRunID)
	if err != nil {
		t.Fatalf("queue runnable task runs: %v", err)
	}
	if len(queued) != 2 {
		t.Fatalf("expected two queued task runs, got %#v", queued)
	}
	assertSchedulerOutboxStatusCount(t, pool, fixture.workflowRunID, "pending", 2)

	publisher := &fakePublisher{}
	dispatcher := NewOutboxDispatcher(repo, publisher)
	if err := dispatcher.DispatchPendingTaskOutboxEvents(context.Background()); err != nil {
		t.Fatalf("dispatch recovered outbox events: %v", err)
	}

	if len(publisher.messages) != 2 {
		t.Fatalf("expected two recovered publishes, got %#v", publisher.messages)
	}
	assertSchedulerOutboxPublishedCount(t, pool, fixture.workflowRunID, 2)
	assertSchedulerOutboxStatusCount(t, pool, fixture.workflowRunID, "pending", 0)

	if err := dispatcher.DispatchPendingTaskOutboxEvents(context.Background()); err != nil {
		t.Fatalf("dispatch no-op recovery pass: %v", err)
	}
	if len(publisher.messages) != 2 {
		t.Fatalf("expected second recovery pass to be a no-op, got %#v", publisher.messages)
	}
}

func schedulerOutboxTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	schedulerOutboxPoolOnce.Do(func() {
		schedulerOutboxShared, schedulerOutboxPoolErr = testdb.Open(context.Background(), "scheduler")
	})
	if schedulerOutboxPoolErr != nil {
		t.Skipf("postgres not available for Day 11 outbox recovery tests (run `make postgres-up`): %v", schedulerOutboxPoolErr)
	}
	return schedulerOutboxShared
}

type schedulerOutboxFixture struct {
	workflowName  string
	workflowID    string
	workflowRunID string
}

func seedSchedulerOutboxRoots(t *testing.T, pool *pgxpool.Pool, count int) schedulerOutboxFixture {
	t.Helper()

	ctx := context.Background()
	fixture := schedulerOutboxFixture{
		workflowName:  fmt.Sprintf("day11-outbox-recovery-%d", time.Now().UnixNano()),
		workflowID:    uuid.NewString(),
		workflowRunID: uuid.NewString(),
	}
	if _, err := pool.Exec(ctx, `INSERT INTO workflows (id, name) VALUES ($1, $2)`, fixture.workflowID, fixture.workflowName); err != nil {
		t.Fatalf("insert workflow: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO workflow_runs (id, workflow_id, status)
		VALUES ($1, $2, $3)
	`, fixture.workflowRunID, fixture.workflowID, workflow.WorkflowRunStatusRunning); err != nil {
		t.Fatalf("insert workflow run: %v", err)
	}
	for i := 0; i < count; i++ {
		taskID := uuid.NewString()
		if _, err := pool.Exec(ctx, `
			INSERT INTO tasks (id, workflow_id, name, executor_type)
			VALUES ($1, $2, $3, $4)
		`, taskID, fixture.workflowID, fmt.Sprintf("task-%d", i), "log"); err != nil {
			t.Fatalf("insert task: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO task_runs (id, workflow_id, workflow_run_id, task_id, status)
			VALUES ($1, $2, $3, $4, $5)
		`, uuid.NewString(), fixture.workflowID, fixture.workflowRunID, taskID, workflow.TaskRunStatusPending); err != nil {
			t.Fatalf("insert task run: %v", err)
		}
	}

	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM task_outbox_events WHERE workflow_id = $1`, fixture.workflowID)
		_, _ = pool.Exec(ctx, `DELETE FROM task_runs WHERE workflow_id = $1`, fixture.workflowID)
		_, _ = pool.Exec(ctx, `DELETE FROM workflow_runs WHERE workflow_id = $1`, fixture.workflowID)
		_, _ = pool.Exec(ctx, `DELETE FROM tasks WHERE workflow_id = $1`, fixture.workflowID)
		_, _ = pool.Exec(ctx, `DELETE FROM workflows WHERE id = $1`, fixture.workflowID)
	})

	return fixture
}

func assertSchedulerOutboxStatusCount(t *testing.T, pool *pgxpool.Pool, workflowRunID, status string, want int) {
	t.Helper()

	var got int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*)
		FROM task_outbox_events
		WHERE workflow_run_id = $1
			AND status = $2
	`, workflowRunID, status).Scan(&got); err != nil {
		t.Fatalf("count outbox events: %v", err)
	}
	if got != want {
		t.Fatalf("expected %d %s outbox events, got %d", want, status, got)
	}
}

func assertSchedulerOutboxPublishedCount(t *testing.T, pool *pgxpool.Pool, workflowRunID string, want int) {
	t.Helper()

	var got int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*)
		FROM task_outbox_events
		WHERE workflow_run_id = $1
			AND status = 'published'
			AND redis_message_id IS NOT NULL
			AND published_at IS NOT NULL
	`, workflowRunID).Scan(&got); err != nil {
		t.Fatalf("count published outbox events: %v", err)
	}
	if got != want {
		t.Fatalf("expected %d published outbox events, got %d", want, got)
	}
}

type publisherFunc func(context.Context, queue.TaskMessage) (string, error)

func (f publisherFunc) PublishTask(ctx context.Context, message queue.TaskMessage) (string, error) {
	return f(ctx, message)
}

func TestOutboxDispatcherRecordsResultWhenShutdownInterruptsPublish(t *testing.T) {
	for name, tt := range map[string]struct {
		id         string
		publishErr error
		wantStatus string
	}{
		"published before shutdown":  {id: "1-0", wantStatus: "published"},
		"publish failed by shutdown": {publishErr: context.Canceled, wantStatus: "pending"},
	} {
		t.Run(name, func(t *testing.T) {
			pool := schedulerOutboxTestPool(t)
			fixture := seedSchedulerOutboxRoots(t, pool, 1)
			repo := workflow.NewPostgresRepository(pool)
			if _, err := repo.QueueRunnableTaskRuns(context.Background(), fixture.workflowRunID); err != nil {
				t.Fatalf("queue runnable task runs: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			dispatcher := NewOutboxDispatcher(repo, publisherFunc(func(context.Context, queue.TaskMessage) (string, error) {
				cancel()
				return tt.id, tt.publishErr
			}))
			if err := dispatcher.DispatchPendingTaskOutboxEvents(ctx); err != nil {
				t.Fatalf("dispatch during shutdown: %v", err)
			}
			assertSchedulerOutboxStatusCount(t, pool, fixture.workflowRunID, tt.wantStatus, 1)
		})
	}
}

func TestOutboxDispatcherRepublishesAfterCrashBetweenPublishAndRecord(t *testing.T) {
	pool := schedulerOutboxTestPool(t)
	ctx := context.Background()
	fixture := seedSchedulerOutboxRoots(t, pool, 1)
	repo := workflow.NewPostgresRepository(pool)
	if _, err := repo.QueueRunnableTaskRuns(ctx, fixture.workflowRunID); err != nil {
		t.Fatalf("queue runnable task runs: %v", err)
	}
	publisher := &fakePublisher{}
	events, err := repo.ClaimPendingTaskOutboxEvents(ctx)
	if err != nil || len(events) != 1 {
		t.Fatalf("claim outbox event: %#v, %v", events, err)
	}
	// First dispatcher publishes, then dies before recording it.
	_, _ = publisher.PublishTask(ctx, queue.TaskMessage{TaskRunID: events[0].TaskRunID})
	if _, err := pool.Exec(ctx, `UPDATE task_outbox_events SET lease_expires_at = now() WHERE id = $1`, events[0].ID); err != nil {
		t.Fatal(err)
	}

	if err := NewOutboxDispatcher(repo, publisher).DispatchPendingTaskOutboxEvents(ctx); err != nil {
		t.Fatalf("dispatch after lease expiry: %v", err)
	}
	if len(publisher.messages) != 2 || publisher.messages[0].TaskRunID != publisher.messages[1].TaskRunID {
		t.Fatalf("expected one duplicate publish for the same task run, got %#v", publisher.messages)
	}
	assertSchedulerOutboxPublishedCount(t, pool, fixture.workflowRunID, 1)
}

func TestOutboxDispatcherContinuesAfterLosingAClaim(t *testing.T) {
	pool := schedulerOutboxTestPool(t)
	ctx := context.Background()
	fixture := seedSchedulerOutboxRoots(t, pool, 2)
	repo := workflow.NewPostgresRepository(pool)
	if _, err := repo.QueueRunnableTaskRuns(ctx, fixture.workflowRunID); err != nil {
		t.Fatalf("queue runnable task runs: %v", err)
	}
	stolen := false
	dispatcher := NewOutboxDispatcher(repo, publisherFunc(func(_ context.Context, message queue.TaskMessage) (string, error) {
		if !stolen {
			stolen = true
			if _, err := pool.Exec(ctx, `UPDATE task_outbox_events SET claim_token = gen_random_uuid() WHERE task_run_id = $1`, message.TaskRunID); err != nil {
				t.Fatal(err)
			}
		}
		return "1-0", nil
	}))
	if err := dispatcher.DispatchPendingTaskOutboxEvents(ctx); err != nil {
		t.Fatalf("dispatch with one lost claim: %v", err)
	}
	assertSchedulerOutboxStatusCount(t, pool, fixture.workflowRunID, "publishing", 1)
	assertSchedulerOutboxPublishedCount(t, pool, fixture.workflowRunID, 1)
}
