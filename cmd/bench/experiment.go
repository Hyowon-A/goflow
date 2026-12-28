package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type result struct {
	Options     options            `json:"options"`
	Environment map[string]string  `json:"environment"`
	Repetitions []repetition       `json:"repetitions,omitempty"`
	Median      *repetition        `json:"median,omitempty"`
	Usage       map[string]float64 `json:"usage,omitempty"`
	DBWaits     map[string]int     `json:"active_db_sessions_by_wait,omitempty"`
	Failure     *failureResult     `json:"failure,omitempty"`
}

type repetition struct {
	Submitted   int     `json:"submitted"`
	Completed   int     `json:"completed"`
	Seconds     float64 `json:"seconds"`
	PerSecond   float64 `json:"workflows_per_second"`
	P50ms       float64 `json:"p50_ms"`
	P95ms       float64 `json:"p95_ms"`
	P99ms       float64 `json:"p99_ms"`
	QueueWaitMS float64 `json:"median_task_queue_wait_ms"`
	AttemptMS   float64 `json:"median_task_attempt_ms"`
}

type failureResult struct {
	TasksSubmitted       int              `json:"tasks_submitted"`
	TasksCompleted       int              `json:"tasks_completed"`
	TasksDeadLettered    int              `json:"tasks_dead_lettered"`
	TasksUnfinished      int              `json:"tasks_unfinished"`
	TasksLost            int              `json:"tasks_lost"`
	RunsCompleted        int              `json:"runs_completed"`
	Executions           int              `json:"executions"`
	EffectsApplied       int              `json:"effects_applied"`
	RepeatedWritesBlock  int              `json:"repeated_writes_blocked"`
	DuplicateCompletions int              `json:"tasks_completed_more_than_once"`
	RepublishedEvents    int              `json:"outbox_events_claimed_more_than_once"`
	PendingAtEnd         int64            `json:"redis_pending_at_end"`
	Crashes              int              `json:"crashes"`
	AffectedTasks        int              `json:"affected_tasks"`
	RecoveryMS           []float64        `json:"recovery_ms"`
	RecoveryP50ms        float64          `json:"recovery_p50_ms"`
	RecoveryP95ms        float64          `json:"recovery_p95_ms"`
	SurvivorMetrics      map[string]int64 `json:"surviving_worker_metrics"`
}

func run(ctx context.Context, o options) (*result, error) {
	c, err := startCluster(ctx, o)
	if err != nil {
		return nil, err
	}
	stopped := false
	defer func() {
		if !stopped {
			c.stop()
		}
	}()
	fmt.Fprintln(os.Stderr, "process logs (kept on failure):", c.workDir)

	r := &result{Options: o, Environment: c.environment(ctx)}
	if o.injectsFaults() {
		r.Failure, err = c.runFailure(ctx, o)
		if err == nil {
			_ = os.RemoveAll(c.workDir)
		}
		return r, err
	}

	if _, err := c.submitAndWait(ctx, o.Warmup, o.Concurrency); err != nil {
		return r, fmt.Errorf("warm up: %w", err)
	}
	sampleCtx, stopSampling := context.WithCancel(ctx)
	defer stopSampling()
	waits := make(chan map[string]int, 1)
	go func() { waits <- c.sampleDBWaits(sampleCtx) }()
	started := time.Now()
	for i := range o.Repeat {
		ids, err := c.submitAndWait(ctx, o.Runs, o.Concurrency)
		if err != nil {
			return r, fmt.Errorf("repetition %d: %w", i+1, err)
		}
		measured, err := c.measure(ctx, ids)
		if err != nil {
			return r, err
		}
		r.Repetitions = append(r.Repetitions, measured)
	}
	elapsed := time.Since(started).Seconds()
	stopSampling()
	r.DBWaits = <-waits
	r.Median = medianRepetition(r.Repetitions)

	c.stop() // CPU time is known only after the processes exit; includes warm-up.
	stopped = true
	var workerCPU float64
	for _, p := range c.workers {
		workerCPU += (p.cmd.ProcessState.UserTime() + p.cmd.ProcessState.SystemTime()).Seconds()
	}
	_ = os.RemoveAll(c.workDir)
	r.Usage = map[string]float64{
		"measured_seconds":         elapsed,
		"total_worker_cpu_seconds": workerCPU,
		"api_cpu_seconds":          (c.api.cmd.ProcessState.UserTime() + c.api.cmd.ProcessState.SystemTime()).Seconds(),
	}
	return r, nil
}

func (c *cluster) environment(ctx context.Context) map[string]string {
	env := map[string]string{
		"host":             fmt.Sprintf("%s/%s, %d CPUs", runtime.GOOS, runtime.GOARCH, runtime.NumCPU()),
		"go":               runtime.Version(),
		"commit":           os.Getenv("BENCH_COMMIT"),
		"docker":           os.Getenv("BENCH_DOCKER"),
		"worker_pool_size": fmt.Sprint(workerPoolSize),
		"api_pool_size":    fmt.Sprint(apiPoolSize),
	}
	for key, setting := range map[string]string{"postgres": "server_version", "postgres_max_connections": "max_connections", "postgres_synchronous_commit": "synchronous_commit"} {
		var value string
		if err := c.db.QueryRow(ctx, `SELECT current_setting($1)`, setting).Scan(&value); err == nil {
			env[key] = value
		}
	}
	return env
}

// submitAndWait keeps `concurrency` runs in flight and returns once all finish. On
// error it also returns the IDs submitted so far.
func (c *cluster) submitAndWait(ctx context.Context, runs, concurrency int) ([]string, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex
	var ids []string
	waiting := map[string]chan struct{}{}

	pollCtx, stopPolling := context.WithCancel(ctx)
	defer stopPolling()
	go func() {
		for pollCtx.Err() == nil {
			time.Sleep(5 * time.Millisecond)
			mu.Lock()
			active := make([]string, 0, len(waiting))
			for id := range waiting {
				active = append(active, id)
			}
			mu.Unlock()
			if len(active) == 0 {
				continue
			}
			finished, err := c.strings(pollCtx, `
				SELECT id::text FROM workflow_runs WHERE id = ANY($1::uuid[]) AND status IN ('completed', 'failed')
			`, active)
			if err != nil {
				if pollCtx.Err() == nil {
					cancel(err)
				}
				return
			}
			mu.Lock()
			for _, id := range finished {
				close(waiting[id])
				delete(waiting, id)
			}
			mu.Unlock()
		}
	}()

	slots := make(chan struct{}, runs)
	for range runs {
		slots <- struct{}{}
	}
	close(slots)
	var wg sync.WaitGroup
	for range min(concurrency, runs) {
		wg.Go(func() {
			for range slots {
				id, err := c.post(ctx, "/workflows/"+c.workflowID+"/runs", map[string]any{})
				if err != nil {
					cancel(err)
					return
				}
				done := make(chan struct{})
				mu.Lock()
				ids = append(ids, id)
				waiting[id] = done
				mu.Unlock()
				select {
				case <-done:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	wg.Wait()
	return ids, context.Cause(ctx)
}

func (c *cluster) strings(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := c.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

// measure uses database timestamps only, so clocks are never mixed.
func (c *cluster) measure(ctx context.Context, ids []string) (repetition, error) {
	r := repetition{Submitted: len(ids)}
	err := c.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'completed'),
			extract(epoch FROM max(completed_at) - min(created_at))::float8,
			percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at) * 1000)::float8,
			percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at) * 1000)::float8,
			percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at) * 1000)::float8
		FROM workflow_runs WHERE id = ANY($1::uuid[])
	`, ids).Scan(&r.Completed, &r.Seconds, &r.P50ms, &r.P95ms, &r.P99ms)
	if err != nil {
		return r, fmt.Errorf("measure runs: %w", err)
	}
	if r.Completed != r.Submitted {
		return r, fmt.Errorf("only %d of %d runs completed", r.Completed, r.Submitted)
	}
	r.PerSecond = float64(r.Completed) / r.Seconds
	err = c.db.QueryRow(ctx, `
		SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM tr.started_at - e.created_at) * 1000)::float8,
			percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM tr.completed_at - tr.started_at) * 1000)::float8
		FROM task_runs tr JOIN task_outbox_events e ON e.task_run_id = tr.id
		WHERE tr.workflow_run_id = ANY($1::uuid[])
	`, ids).Scan(&r.QueueWaitMS, &r.AttemptMS)
	if err != nil {
		return r, fmt.Errorf("measure tasks: %w", err)
	}
	return r, nil
}

func medianRepetition(all []repetition) *repetition {
	pick := func(value func(repetition) float64) float64 {
		values := make([]float64, 0, len(all))
		for _, r := range all {
			values = append(values, value(r))
		}
		return percentile(values, 0.5)
	}
	return &repetition{
		Submitted: all[0].Submitted, Completed: all[0].Completed,
		Seconds:     pick(func(r repetition) float64 { return r.Seconds }),
		PerSecond:   pick(func(r repetition) float64 { return r.PerSecond }),
		P50ms:       pick(func(r repetition) float64 { return r.P50ms }),
		P95ms:       pick(func(r repetition) float64 { return r.P95ms }),
		P99ms:       pick(func(r repetition) float64 { return r.P99ms }),
		QueueWaitMS: pick(func(r repetition) float64 { return r.QueueWaitMS }),
		AttemptMS:   pick(func(r repetition) float64 { return r.AttemptMS }),
	}
}

// percentile is nearest-rank; it returns 0 for no values.
func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Sorted(slices.Values(values))
	return sorted[max(int(math.Ceil(p*float64(len(sorted))))-1, 0)]
}

// sampleDBWaits counts what active sessions are waiting on, every 100ms.
func (c *cluster) sampleDBWaits(ctx context.Context) map[string]int {
	counts := map[string]int{}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return counts
		case <-ticker.C:
			waits, err := c.strings(ctx, `
				SELECT coalesce(wait_event_type || ':' || wait_event, 'running') FROM pg_stat_activity
				WHERE datname = current_database() AND state = 'active' AND pid <> pg_backend_pid()
			`)
			if err != nil {
				continue
			}
			counts["samples"]++
			for _, wait := range waits {
				counts[wait]++
			}
		}
	}
}

type injury struct {
	at    time.Time
	tasks []string
}

func (c *cluster) runFailure(ctx context.Context, o options) (*failureResult, error) {
	injuries := make(chan injury, o.Crash)
	watchErrs := make(chan error, o.Crash+1)
	var watchers sync.WaitGroup
	for _, p := range c.workers[:o.Crash] {
		watchers.Go(func() {
			select {
			case <-p.exited:
			case <-ctx.Done():
				watchErrs <- fmt.Errorf("%s never crashed", p.name)
				return
			}
			found, err := c.findAffected(ctx, p.name)
			if err != nil {
				watchErrs <- fmt.Errorf("inspect crash of %s: %w", p.name, err)
				return
			}
			injuries <- found
		})
	}
	if o.Scenario == "kill_workers" {
		go c.killPartway(ctx, o, watchErrs)
	}

	ids, runErr := c.submitAndWait(ctx, o.Runs, o.Concurrency)
	watchers.Wait()
	close(injuries)

	// Report even after a timeout, so unfinished work is visible.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	f := &failureResult{TasksSubmitted: 4 * len(ids)}
	injuredAt := map[string]time.Time{}
	for found := range injuries {
		f.Crashes++
		for _, task := range found.tasks {
			if at, seen := injuredAt[task]; !seen || found.at.Before(at) {
				injuredAt[task] = found.at
			}
		}
	}
	if err := c.summarizeFailure(ctx, f, ids, injuredAt); err != nil {
		return f, err
	}

	select {
	case err := <-watchErrs:
		runErr = errors.Join(runErr, err)
	default:
	}
	if runErr != nil {
		return f, runErr
	}
	if f.TasksLost+f.TasksUnfinished+f.TasksDeadLettered+f.DuplicateCompletions > 0 || f.RunsCompleted != o.Runs ||
		f.EffectsApplied != f.TasksSubmitted || f.AffectedTasks == 0 || f.PendingAtEnd != 0 {
		return f, errors.New("unexpected outcome, see the report")
	}
	return f, nil
}

// killPartway sends SIGKILL to the first Crash workers once 30% of tasks are done.
func (c *cluster) killPartway(ctx context.Context, o options, errs chan<- error) {
	for {
		var done int
		if err := c.db.QueryRow(ctx, `SELECT count(*) FROM task_runs WHERE status = 'completed'`).Scan(&done); err != nil {
			errs <- fmt.Errorf("watch progress: %w", err)
			return
		}
		if done*10 >= o.Runs*4*3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The threshold is noticed just after a task ends; wait to land mid-task.
	time.Sleep(o.TaskDuration / 2)
	for _, p := range c.workers[:o.Crash] {
		_ = p.cmd.Process.Kill()
	}
}

// findAffected lists unfinished task runs the dead worker was holding: messages it
// had received, leases it owned, and outbox events it had claimed.
func (c *cluster) findAffected(ctx context.Context, worker string) (injury, error) {
	var found injury
	if err := c.db.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&found.at); err != nil {
		return found, err
	}
	const publishing = `SELECT task_run_id || ' ' || coalesce(claim_token::text, '') FROM task_outbox_events WHERE status = 'publishing'`
	before, err := c.strings(ctx, publishing)
	if err != nil {
		return found, err
	}
	tasks, err := c.strings(ctx, `SELECT id::text FROM task_runs WHERE status = 'running' AND locked_by = $1`, worker)
	if err != nil {
		return found, err
	}
	pending, err := c.redis.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: c.stream, Group: consumerGroup, Start: "-", End: "+", Count: 100, Consumer: worker,
	}).Result()
	if err != nil {
		return found, err
	}
	for _, entry := range pending {
		messages, err := c.redis.XRange(ctx, c.stream, entry.ID, entry.ID).Result()
		if err != nil {
			return found, err
		}
		for _, message := range messages {
			tasks = append(tasks, fmt.Sprint(message.Values["task_run_id"]))
		}
	}
	// A claim still held after 500ms belongs to a dead dispatcher, not a busy one.
	time.Sleep(500 * time.Millisecond)
	after, err := c.strings(ctx, publishing)
	if err != nil {
		return found, err
	}
	for _, claim := range before {
		if slices.Contains(after, claim) {
			tasks = append(tasks, strings.Fields(claim)[0])
		}
	}
	// Tasks that finished before the crash were not interrupted.
	found.tasks, err = c.strings(ctx, `
		SELECT DISTINCT id::text FROM task_runs WHERE id = ANY($1::uuid[]) AND (completed_at IS NULL OR completed_at > $2)
	`, tasks, found.at)
	return found, err
}

func (c *cluster) summarizeFailure(ctx context.Context, f *failureResult, ids []string, injuredAt map[string]time.Time) error {
	if err := c.db.QueryRow(ctx, `
		SELECT count(*),
			count(*) FILTER (WHERE status = 'completed'),
			count(*) FILTER (WHERE status = 'dead_letter'),
			count(*) FILTER (WHERE status NOT IN ('completed', 'dead_letter'))
		FROM task_runs WHERE workflow_run_id = ANY($1::uuid[])
	`, ids).Scan(&f.TasksLost, &f.TasksCompleted, &f.TasksDeadLettered, &f.TasksUnfinished); err != nil {
		return err
	}
	f.TasksLost = f.TasksSubmitted - f.TasksLost // Submitted but absent from the database.
	if err := c.db.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM workflow_runs WHERE id = ANY($1::uuid[]) AND status = 'completed'),
			(SELECT count(*) FROM bench_executions),
			(SELECT count(*) FROM bench_effects),
			(SELECT count(*) FROM (
				SELECT 1 FROM task_attempts WHERE status = 'completed' GROUP BY task_run_id HAVING count(*) > 1
			) repeated),
			(SELECT count(*) FROM task_outbox_events WHERE attempt_count > 1)
	`, ids).Scan(&f.RunsCompleted, &f.Executions, &f.EffectsApplied, &f.DuplicateCompletions, &f.RepublishedEvents); err != nil {
		return err
	}
	f.RepeatedWritesBlock = f.Executions - f.EffectsApplied

	f.AffectedTasks = len(injuredAt)
	for task, at := range injuredAt {
		var completedAt *time.Time
		if err := c.db.QueryRow(ctx, `SELECT completed_at FROM task_runs WHERE id = $1 AND status = 'completed'`, task).Scan(&completedAt); err == nil && completedAt != nil {
			f.RecoveryMS = append(f.RecoveryMS, float64(completedAt.Sub(at).Microseconds())/1000)
		}
	}
	slices.Sort(f.RecoveryMS)
	f.RecoveryP50ms, f.RecoveryP95ms = percentile(f.RecoveryMS, 0.50), percentile(f.RecoveryMS, 0.95)

	// Messages for tasks that finished before their acknowledgement are cleared by
	// the next reclaim scan.
	deadline := time.Now().Add(3 * faultLease)
	for {
		pending, err := c.redis.XPending(ctx, c.stream, consumerGroup).Result()
		if err != nil {
			return err
		}
		f.PendingAtEnd = pending.Count
		if pending.Count == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	var err error
	f.SurvivorMetrics, err = c.workerCounters(ctx)
	return err
}
