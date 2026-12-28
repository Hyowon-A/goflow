package scheduler

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Hyowon-A/goflow/internal/queue"
	"github.com/Hyowon-A/goflow/internal/workflow"
	"github.com/jackc/pgx/v5/pgxpool"
)

type diamondRun struct {
	t    *testing.T
	pool *pgxpool.Pool
	repo *workflow.PostgresRepository
	id   string
}

// newDiamondRun creates A -> B, C -> D and stops where the API would if it died
// before queueing the root task.
func newDiamondRun(t *testing.T) *diamondRun {
	t.Helper()
	ctx := context.Background()
	pool := schedulerOutboxTestPool(t)
	repo := workflow.NewPostgresRepository(pool)
	service := workflow.NewService(repo)
	created, err := service.CreateWorkflow(ctx, workflow.CreateWorkflowInput{Name: fmt.Sprintf("diamond-%d", time.Now().UnixNano())})
	if err != nil {
		t.Fatalf("create workflow: %v", err)
	}
	ids := map[string]string{}
	for _, name := range []string{"A", "B", "C", "D"} {
		task, err := service.CreateTask(ctx, created.ID, workflow.CreateTaskInput{Name: name, ExecutorType: "log"})
		if err != nil {
			t.Fatalf("create task: %v", err)
		}
		ids[name] = task.ID
	}
	for _, edge := range []string{"AB", "AC", "BD", "CD"} {
		if _, err := service.CreateDependency(ctx, created.ID, workflow.CreateDependencyInput{
			PredecessorTaskID: ids[edge[:1]], SuccessorTaskID: ids[edge[1:]],
		}); err != nil {
			t.Fatalf("create dependency: %v", err)
		}
	}
	run, err := service.CreateWorkflowRun(ctx, created.ID, workflow.CreateWorkflowRunInput{})
	if err != nil {
		t.Fatalf("create workflow run: %v", err)
	}
	t.Cleanup(func() { // Keep this run out of later sweeps and dispatches.
		_, _ = pool.Exec(ctx, `DELETE FROM task_outbox_events WHERE workflow_run_id = $1`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM task_runs WHERE workflow_run_id = $1`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM workflow_runs WHERE id = $1`, run.ID)
	})
	return &diamondRun{t: t, pool: pool, repo: repo, id: run.ID}
}

func (d *diamondRun) set(status workflow.TaskRunStatus, tasks ...string) {
	d.t.Helper()
	if _, err := d.pool.Exec(context.Background(), `
		UPDATE task_runs SET status = $1
		FROM tasks WHERE tasks.id = task_runs.task_id AND workflow_run_id = $2 AND tasks.name = ANY($3)
	`, status, d.id, tasks); err != nil {
		d.t.Fatalf("set task status: %v", err)
	}
}

// reconcile runs three recovery loops at once, as three workers would.
func (d *diamondRun) reconcile() *fakeMetrics {
	d.t.Helper()
	publisher := publisherFunc(func(context.Context, queue.TaskMessage) (string, error) { return "1-0", nil })
	total := &fakeMetrics{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			metrics := &fakeMetrics{}
			if err := NewServiceWithMetrics(d.repo, publisher, metrics).ReconcileWorkflowRuns(context.Background()); err != nil {
				d.t.Errorf("reconcile: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			for name, count := range metrics.counts {
				total.Add(name, count)
			}
		})
	}
	wg.Wait()
	return total
}

func (d *diamondRun) expect(runStatus string, events map[string]int) {
	d.t.Helper()
	ctx := context.Background()
	var status string
	if err := d.pool.QueryRow(ctx, `SELECT status FROM workflow_runs WHERE id = $1`, d.id).Scan(&status); err != nil {
		d.t.Fatal(err)
	}
	got := map[string]int{}
	rows, err := d.pool.Query(ctx, `
		SELECT t.name FROM task_outbox_events e JOIN tasks t ON t.id = e.task_id WHERE e.workflow_run_id = $1
	`, d.id)
	if err != nil {
		d.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			d.t.Fatal(err)
		}
		got[name]++
	}
	if status != runStatus || !reflect.DeepEqual(got, events) {
		d.t.Fatalf("expected run %s with events %v, got %s with %v", runStatus, events, status, got)
	}
}

func TestReconcileQueuesRootsAfterAPICrash(t *testing.T) {
	d := newDiamondRun(t)
	d.reconcile()
	d.expect("pending", map[string]int{"A": 1})
}

func TestReconcileQueuesSuccessorsAfterWorkerCrash(t *testing.T) {
	d := newDiamondRun(t)
	d.set(workflow.TaskRunStatusCompleted, "A") // Crash before B and C are queued.
	d.reconcile()
	d.expect("pending", map[string]int{"B": 1, "C": 1})

	d.set(workflow.TaskRunStatusCompleted, "B")
	d.set(workflow.TaskRunStatusRunning, "C")
	d.reconcile()
	d.expect("pending", map[string]int{"B": 1, "C": 1})

	d.set(workflow.TaskRunStatusCompleted, "C")
	d.reconcile()
	d.expect("pending", map[string]int{"B": 1, "C": 1, "D": 1})
}

func TestConcurrentPredecessorCompletionQueuesSuccessorOnce(t *testing.T) {
	d := newDiamondRun(t)
	d.set(workflow.TaskRunStatusCompleted, "A")
	d.set(workflow.TaskRunStatusRunning, "B", "C")
	service := NewService(d.repo, publisherFunc(func(context.Context, queue.TaskMessage) (string, error) { return "1-0", nil }))
	var wg sync.WaitGroup
	for _, name := range []string{"B", "C"} {
		wg.Go(func() {
			if _, err := d.pool.Exec(context.Background(), `
				UPDATE task_runs SET status = 'completed'
				FROM tasks WHERE tasks.id = task_runs.task_id AND workflow_run_id = $1 AND tasks.name = $2
			`, d.id, name); err != nil {
				t.Errorf("complete %s: %v", name, err)
			}
			if err := service.QueueRunnableTaskRuns(context.Background(), d.id); err != nil {
				t.Errorf("queue successors of %s: %v", name, err)
			}
		})
	}
	wg.Wait()
	d.expect("pending", map[string]int{"D": 1})
}

func TestReconcileFinalizesCompletedRunOnce(t *testing.T) {
	d := newDiamondRun(t)
	d.set(workflow.TaskRunStatusCompleted, "A", "B", "C", "D") // Crash before finalizing.
	metrics := d.reconcile()
	d.expect("completed", map[string]int{})
	if got := metrics.counts["goflow_workflow_runs_completed_total"]; got != 1 {
		t.Fatalf("expected one completion across three loops, got %d", got)
	}
}

func TestReconcileFailsRunWithDeadLetterWithoutQueueingMore(t *testing.T) {
	d := newDiamondRun(t)
	d.set(workflow.TaskRunStatusCompleted, "A")
	d.set(workflow.TaskRunStatusDeadLetter, "B") // C is still runnable.
	metrics := d.reconcile()
	d.expect("failed", map[string]int{})
	if metrics.counts["goflow_workflow_runs_failed_total"] != 1 || metrics.counts["goflow_task_runs_queued_total"] != 0 {
		t.Fatalf("expected one failure and nothing queued, got %v", metrics.counts)
	}
}
