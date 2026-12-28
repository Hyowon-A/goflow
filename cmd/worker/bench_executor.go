//go:build faultinject

package main

import (
	"context"
	"os"

	"github.com/Hyowon-A/goflow/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

func benchExecutors() map[string]worker.Executor {
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		panic(err)
	}
	return map[string]worker.Executor{"bench_effect": effectExecutor{pool}}
}

// effectExecutor logs every execution, applies one write per task run, then works
// for a while, so a crash during the work leaves an effect that a rerun repeats.
type effectExecutor struct{ pool *pgxpool.Pool }

func (e effectExecutor) Execute(ctx context.Context, in worker.ExecutionInput) (worker.ExecutionResult, error) {
	if _, err := e.pool.Exec(ctx, `INSERT INTO bench_executions (task_run_id) VALUES ($1)`, in.TaskRunID); err != nil {
		return worker.ExecutionResult{}, err
	}
	if _, err := e.pool.Exec(ctx, `INSERT INTO bench_effects (task_run_id) VALUES ($1) ON CONFLICT DO NOTHING`, in.TaskRunID); err != nil {
		return worker.ExecutionResult{}, err
	}
	return worker.SleepExecutor{}.Execute(ctx, worker.ExecutionInput{Config: in.Config})
}
