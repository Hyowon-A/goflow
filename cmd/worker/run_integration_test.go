package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Hyowon-A/goflow/internal/config"
	"github.com/Hyowon-A/goflow/internal/queue"
	"github.com/Hyowon-A/goflow/internal/scheduler"
	"github.com/Hyowon-A/goflow/internal/testdb"
	"github.com/Hyowon-A/goflow/internal/worker"
	"github.com/Hyowon-A/goflow/internal/workflow"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

var (
	workerPoolOnce sync.Once
	workerPool     *pgxpool.Pool
	workerPoolErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if workerPool != nil {
		workerPool.Close()
	}
	os.Exit(code)
}

type executorFunc func(context.Context, worker.ExecutionInput) (worker.ExecutionResult, error)

func (f executorFunc) Execute(ctx context.Context, in worker.ExecutionInput) (worker.ExecutionResult, error) {
	return f(ctx, in)
}

type workerHarness struct {
	t         *testing.T
	cfg       config.Config
	service   *workflow.Service
	scheduler *scheduler.Service
}

// newWorkerHarness submits work the way the API does; only runWorker schedules
// anything afterwards.
func newWorkerHarness(t *testing.T) *workerHarness {
	t.Helper()
	workerPoolOnce.Do(func() { workerPool, workerPoolErr = testdb.Open(context.Background(), "worker_cmd") })
	if workerPoolErr != nil {
		t.Skipf("postgres not available (run `make postgres-up`): %v", workerPoolErr)
	}
	url, err := testdb.URL("worker_cmd")
	if err != nil {
		t.Fatal(err)
	}
	id := time.Now().UnixNano()
	cfg := config.Config{
		DatabaseURL:             url,
		RedisAddr:               "localhost:6379",
		QueueStreamName:         fmt.Sprintf("goflow:worker-test:%d", id),
		QueueConsumerGroup:      "workers",
		QueueBlockTimeout:       20 * time.Millisecond,
		WorkerID:                fmt.Sprintf("worker-%d", id),
		WorkerLeaseDuration:     5 * time.Second,
		WorkerHeartbeatInterval: time.Second,
		WorkerRecoveryInterval:  50 * time.Millisecond,
	}
	client := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not available (run `make redis-up`): %v", err)
	}
	publisher, err := queue.NewRedisStreamPublisher(queue.Config{Addr: cfg.RedisAddr, StreamName: cfg.QueueStreamName})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = publisher.Close()
		client.Del(context.Background(), cfg.QueueStreamName)
		_ = client.Close()
	})
	repo := workflow.NewPostgresRepository(workerPool)
	return &workerHarness{t: t, cfg: cfg, service: workflow.NewService(repo), scheduler: scheduler.NewService(repo, publisher)}
}

func (h *workerHarness) submit(executorType string, maxAttempts int) string {
	h.t.Helper()
	ctx := context.Background()
	created, err := h.service.CreateWorkflow(ctx, workflow.CreateWorkflowInput{Name: fmt.Sprintf("%s-%d", executorType, time.Now().UnixNano())})
	if err != nil {
		h.t.Fatalf("create workflow: %v", err)
	}
	taskConfig := map[string]any{}
	if maxAttempts > 0 {
		taskConfig["retry"] = map[string]any{"max_attempts": maxAttempts, "initial_delay": "10ms"}
	}
	if _, err := h.service.CreateTask(ctx, created.ID, workflow.CreateTaskInput{Name: "task", ExecutorType: executorType, Config: taskConfig}); err != nil {
		h.t.Fatalf("create task: %v", err)
	}
	run, err := h.service.CreateWorkflowRun(ctx, created.ID, workflow.CreateWorkflowRunInput{})
	if err != nil {
		h.t.Fatalf("create workflow run: %v", err)
	}
	if err := h.scheduler.QueueRunnableTaskRuns(ctx, run.ID); err != nil {
		h.t.Fatalf("queue workflow run: %v", err)
	}
	return run.ID
}

func (h *workerHarness) start(executors map[string]worker.Executor) {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	cfg := h.cfg
	go func() { done <- runWorker(ctx, cfg, worker.NewExecutorRegistry(executors)) }()
	h.t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				h.t.Errorf("worker stopped with error: %v", err)
			}
		case <-time.After(5 * time.Second):
			h.t.Error("worker goroutines did not stop")
		}
	})
}

func (h *workerHarness) waitFor(runID, wantRun, wantTask string, wantAttempts int) {
	h.t.Helper()
	var run, task string
	var attempts int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := workerPool.QueryRow(context.Background(), `
			SELECT wr.status, tr.status, tr.attempt_count
			FROM workflow_runs wr JOIN task_runs tr ON tr.workflow_run_id = wr.id
			WHERE wr.id = $1
		`, runID).Scan(&run, &task, &attempts); err != nil {
			h.t.Fatalf("load run: %v", err)
		}
		if run == wantRun && task == wantTask && attempts == wantAttempts {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("expected run=%s task=%s attempts=%d, got run=%s task=%s attempts=%d", wantRun, wantTask, wantAttempts, run, task, attempts)
}

func retryableFailure(context.Context, worker.ExecutionInput) (worker.ExecutionResult, error) {
	return worker.ExecutionResult{FailureReason: "transient", Retryable: true}, nil
}

func TestWorkerRetriesUntilSuccess(t *testing.T) {
	h := newWorkerHarness(t)
	calls := 0
	runID := h.submit("flaky", 3) // Published before any worker exists.
	h.start(map[string]worker.Executor{"flaky": executorFunc(func(ctx context.Context, in worker.ExecutionInput) (worker.ExecutionResult, error) {
		if calls++; calls == 1 {
			return retryableFailure(ctx, in)
		}
		return worker.ExecutionResult{}, nil
	})})
	h.waitFor(runID, "completed", "completed", 2)
}

func TestWorkerStopsRetryingAtMaxAttempts(t *testing.T) {
	h := newWorkerHarness(t)
	three, byDefault := h.submit("broken", 3), h.submit("broken", 0)
	h.start(map[string]worker.Executor{"broken": executorFunc(retryableFailure)})
	h.waitFor(three, "failed", "dead_letter", 3)
	h.waitFor(byDefault, "failed", "dead_letter", 1)
}

func TestWorkerSchedulesWhileTaskIsRunning(t *testing.T) {
	h := newWorkerHarness(t)
	started, release := make(chan struct{}), make(chan struct{})
	h.submit("flaky", 3)
	h.submit("slow", 0)
	h.start(map[string]worker.Executor{
		"flaky": executorFunc(retryableFailure),
		"slow": executorFunc(func(ctx context.Context, _ worker.ExecutionInput) (worker.ExecutionResult, error) {
			close(started)
			select {
			case <-release:
				return worker.ExecutionResult{}, nil
			case <-ctx.Done():
				return worker.ExecutionResult{}, errors.New("cancelled")
			}
		}),
	})
	<-started
	defer close(release)

	// The only worker is busy, so the retry can be republished only by a
	// scheduler loop that runs independently of task execution.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var published int
		if err := workerPool.QueryRow(context.Background(), `
			SELECT count(*) FROM task_outbox_events e JOIN tasks t ON t.id = e.task_id
			JOIN workflows w ON w.id = t.workflow_id
			WHERE t.executor_type = 'flaky' AND e.status = 'published' AND w.created_at > now() - interval '10 seconds'
				AND e.task_run_id IN (SELECT id FROM task_runs WHERE status = 'queued' AND attempt_count = 1)
		`).Scan(&published); err != nil {
			t.Fatal(err)
		}
		if published == 2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("retry was not published while the worker was busy")
}

func (h *workerHarness) shortLease() {
	h.cfg.WorkerLeaseDuration = 300 * time.Millisecond
	h.cfg.WorkerHeartbeatInterval = 50 * time.Millisecond
}

func TestWorkerTakesOverMessageFromWorkerThatDiedBeforeClaiming(t *testing.T) {
	h := newWorkerHarness(t)
	h.shortLease()
	runID := h.submit("ok", 0)
	dead, err := queue.NewRedisStreamConsumer(queue.ConsumerConfig{
		Addr: h.cfg.RedisAddr, StreamName: h.cfg.QueueStreamName, GroupName: h.cfg.QueueConsumerGroup,
		ConsumerName: "dead-worker", BlockTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dead.ReceiveTask(context.Background()); err != nil {
		t.Fatalf("receive as dead worker: %v", err)
	}
	_ = dead.Close()

	h.start(map[string]worker.Executor{"ok": executorFunc(func(context.Context, worker.ExecutionInput) (worker.ExecutionResult, error) {
		return worker.ExecutionResult{}, nil
	})})
	h.waitFor(runID, "completed", "completed", 1)
}

func TestReclaimedMessageDoesNotRerunTaskWithLiveLease(t *testing.T) {
	h := newWorkerHarness(t)
	h.shortLease()
	var calls atomic.Int32
	executors := map[string]worker.Executor{"long": executorFunc(func(ctx context.Context, _ worker.ExecutionInput) (worker.ExecutionResult, error) {
		calls.Add(1)
		select {
		case <-time.After(1200 * time.Millisecond): // Several reclaim intervals.
			return worker.ExecutionResult{}, nil
		case <-ctx.Done():
			return worker.ExecutionResult{}, ctx.Err()
		}
	})}
	runID := h.submit("long", 3)
	h.start(executors)
	h.cfg.WorkerID += "-second"
	h.start(executors)
	h.waitFor(runID, "completed", "completed", 1)
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected one execution, got %d", got)
	}
}

func TestWorkerFailsRunWhenCrashesExhaustAttempts(t *testing.T) {
	h := newWorkerHarness(t)
	runID := h.submit("ok", 0)
	// A worker claimed the only attempt and died; its lease has expired.
	if _, err := workerPool.Exec(context.Background(), `
		UPDATE task_runs SET status = 'running', attempt_count = 1, locked_by = 'dead-worker',
			started_at = now(), lease_expires_at = now() - interval '1 second'
		WHERE workflow_run_id = $1
	`, runID); err != nil {
		t.Fatal(err)
	}
	h.start(map[string]worker.Executor{})
	h.waitFor(runID, "failed", "dead_letter", 1)
}
