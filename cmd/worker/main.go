package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Hyowon-A/goflow/internal/config"
	"github.com/Hyowon-A/goflow/internal/database"
	"github.com/Hyowon-A/goflow/internal/metrics"
	"github.com/Hyowon-A/goflow/internal/queue"
	"github.com/Hyowon-A/goflow/internal/recallify"
	"github.com/Hyowon-A/goflow/internal/scheduler"
	"github.com/Hyowon-A/goflow/internal/worker"
	"github.com/Hyowon-A/goflow/internal/workflow"
	"github.com/joho/godotenv"
)

const processErrorBackoff = 250 * time.Millisecond

func main() {
	if err := run(); err != nil {
		log.Fatalf("goflow worker failed: %v", err)
	}
}

func run() error {
	_ = godotenv.Load()

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	return runWorker(ctx, cfg, newExecutorRegistry())
}

// runWorker processes tasks until ctx is cancelled. Outbox dispatch, retries and
// lease recovery run in their own goroutines so a long task never delays them.
func runWorker(ctx context.Context, cfg config.Config, executors worker.ExecutorRegistry) error {
	db, err := database.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()

	redisConsumer, err := queue.NewRedisStreamConsumer(queue.ConsumerConfig{
		Addr:         cfg.RedisAddr,
		StreamName:   cfg.QueueStreamName,
		GroupName:    cfg.QueueConsumerGroup,
		ConsumerName: cfg.WorkerID,
		BlockTimeout: cfg.QueueBlockTimeout,
		// A live worker may still hold the task, so PostgreSQL decides who runs it.
		ReclaimIdle: cfg.WorkerLeaseDuration,
	})
	if err != nil {
		return err
	}
	defer redisConsumer.Close()

	repo := workflow.NewPostgresRepository(db)
	publisher, err := queue.NewRedisStreamPublisher(queue.Config{
		Addr:       cfg.RedisAddr,
		StreamName: cfg.QueueStreamName,
	})
	if err != nil {
		return err
	}
	defer publisher.Close()

	registry := metrics.NewRegistry()
	registry.Gauge("goflow_outbox_pending", repo.CountPendingTaskOutboxEvents)
	registry.Gauge("goflow_task_runs_running", repo.CountRunningTaskRuns)
	registry.Gauge("goflow_task_runs_expired_leases", repo.CountExpiredRunningTaskRuns)

	outboxDispatcher := scheduler.NewOutboxDispatcherWithMetrics(repo, publisher, registry)
	schedulerService := scheduler.NewServiceWithMetrics(repo, publisher, registry)
	service := worker.NewServiceWithMetrics(
		worker.ServiceConfig{
			WorkerID:          cfg.WorkerID,
			LeaseDuration:     cfg.WorkerLeaseDuration,
			HeartbeatInterval: cfg.WorkerHeartbeatInterval,
		},
		redisConsumer,
		repo,
		repo,
		executors,
		registry,
		schedulerService,
	)

	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer wg.Wait() // Runs before the connections above close.
	defer cancel(nil)

	if cfg.WorkerMetricsPort != "" {
		metricsServer := &http.Server{
			Addr:              ":" + cfg.WorkerMetricsPort,
			Handler:           workerMetricsHandler(registry),
			ReadHeaderTimeout: 5 * time.Second,
		}
		wg.Go(func() {
			log.Printf("starting GoFlow worker metrics on :%s", cfg.WorkerMetricsPort)
			if err := metricsServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				cancel(fmt.Errorf("worker metrics server: %w", err))
			}
		})
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsServer.Shutdown(shutdownCtx)
		}()
	}

	every := func(interval time.Duration, name string, fn func(context.Context) error) {
		wg.Go(func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := fn(ctx); err != nil && ctx.Err() == nil {
						log.Printf("%s failed: %v", name, err)
					}
				}
			}
		})
	}
	every(cfg.QueueBlockTimeout, "task outbox dispatch", outboxDispatcher.DispatchPendingTaskOutboxEvents)
	every(cfg.QueueBlockTimeout, "retry queueing", func(ctx context.Context) error {
		return schedulerService.QueueDueRetryTaskRuns(ctx, time.Now())
	})
	every(cfg.WorkerRecoveryInterval, "recovery", func(ctx context.Context) error {
		return errors.Join(
			schedulerService.RecoverExpiredRunningTaskRuns(ctx),
			schedulerService.ReconcileWorkflowRuns(ctx),
		)
	})

	log.Printf(
		"starting GoFlow worker id=%s stream=%s group=%s",
		cfg.WorkerID,
		cfg.QueueStreamName,
		cfg.QueueConsumerGroup,
	)

	for ctx.Err() == nil {
		err := service.ProcessOne(ctx)
		if err == nil || errors.Is(err, queue.ErrNoMessage) || ctx.Err() != nil {
			continue
		}
		log.Printf("worker process one failed: %v", err)
		select { // Do not spin while PostgreSQL or Redis is down.
		case <-ctx.Done():
		case <-time.After(processErrorBackoff):
		}
	}

	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		return cause
	}
	log.Printf("GoFlow worker stopped gracefully id=%s", cfg.WorkerID)
	return nil
}

func newExecutorRegistry() worker.ExecutorRegistry {
	executors := map[string]worker.Executor{
		worker.ExecutorTypeSleep:              worker.SleepExecutor{},
		worker.ExecutorTypeLog:                worker.NewLogExecutor(log.Default()),
		worker.ExecutorTypeRandomFail:         worker.NewRandomFailExecutor(nil),
		recallify.ExecutorTypeValidateRequest: recallify.RecallifyValidateRequestExecutor{},
		recallify.ExecutorTypeCleanText:       recallify.RecallifyCleanTextExecutor{},
		recallify.ExecutorTypeGenerateMCQs:    recallify.NewRecallifyGenerateMCQsExecutor(recallify.RecallifyClient{}),
		recallify.ExecutorTypeValidateMCQs:    recallify.RecallifyValidateMCQsExecutor{},
		recallify.ExecutorTypeMergeStudySet:   recallify.RecallifyMergeStudySetExecutor{},
		recallify.ExecutorTypeNotifyCallback:  recallify.RecallifyNotifyCallbackExecutor{},
	}
	maps.Copy(executors, benchExecutors())
	return worker.NewExecutorRegistry(executors)
}

func workerMetricsHandler(registry *metrics.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", registry.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
