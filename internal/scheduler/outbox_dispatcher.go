package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Hyowon-A/goflow/internal/fault"
	"github.com/Hyowon-A/goflow/internal/queue"
	"github.com/Hyowon-A/goflow/internal/workflow"
)

const outboxRecordTimeout = 2 * time.Second

type outboxRepository interface {
	ClaimPendingTaskOutboxEvents(ctx context.Context) ([]workflow.TaskOutboxEvent, error)
	MarkTaskOutboxEventPublished(ctx context.Context, input workflow.MarkTaskOutboxEventPublishedInput) error
	RecordTaskOutboxEventFailure(ctx context.Context, input workflow.RecordTaskOutboxEventFailureInput) error
}

type OutboxDispatcher struct {
	repo      outboxRepository
	publisher queue.TaskPublisher
	metrics   Metrics
}

func NewOutboxDispatcher(repo outboxRepository, publisher queue.TaskPublisher) *OutboxDispatcher {
	return NewOutboxDispatcherWithMetrics(repo, publisher, nil)
}

func NewOutboxDispatcherWithMetrics(repo outboxRepository, publisher queue.TaskPublisher, metrics Metrics) *OutboxDispatcher {
	return &OutboxDispatcher{repo: repo, publisher: publisher, metrics: metrics}
}

func (d *OutboxDispatcher) DispatchPendingTaskOutboxEvents(ctx context.Context) error {
	events, err := d.repo.ClaimPendingTaskOutboxEvents(ctx)
	if err != nil {
		return err
	}

	if len(events) > 0 {
		fault.Point("after_outbox_claim")
	}

	for _, event := range events {
		redisID, publishErr := d.publisher.PublishTask(ctx, queue.TaskMessage{
			WorkflowID:    event.WorkflowID,
			WorkflowRunID: event.WorkflowRunID,
			TaskID:        event.TaskID,
			TaskRunID:     event.TaskRunID,
		})
		if err := d.recordResult(ctx, event, redisID, publishErr); errors.Is(err, workflow.ErrTaskOutboxClaimLost) {
			slog.WarnContext(ctx, "task_outbox_claim_lost",
				slog.String("outbox_event_id", event.ID),
				slog.String("task_run_id", event.TaskRunID),
			)
		} else if err != nil {
			return err // The lease returns the rest of the batch.
		}
	}

	return nil
}

// recordResult outlives ctx briefly so a shutdown right after publishing still
// records it. If this fails too, the event is republished when its lease expires.
func (d *OutboxDispatcher) recordResult(ctx context.Context, event workflow.TaskOutboxEvent, redisID string, publishErr error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), outboxRecordTimeout)
	defer cancel()

	if publishErr == nil {
		if err := d.repo.MarkTaskOutboxEventPublished(ctx, workflow.MarkTaskOutboxEventPublishedInput{
			EventID:        event.ID,
			ClaimToken:     event.ClaimToken,
			RedisMessageID: redisID,
		}); err != nil {
			return err
		}
		d.incMetric("goflow_outbox_published_total")
		return nil
	}

	d.incMetric("goflow_outbox_publish_failures_total")
	slog.WarnContext(ctx, "task_outbox_publish_failed",
		slog.String("outbox_event_id", event.ID),
		slog.String("workflow_id", event.WorkflowID),
		slog.String("workflow_run_id", event.WorkflowRunID),
		slog.String("task_id", event.TaskID),
		slog.String("task_run_id", event.TaskRunID),
		slog.String("error", publishErr.Error()),
	)
	return d.repo.RecordTaskOutboxEventFailure(ctx, workflow.RecordTaskOutboxEventFailureInput{
		EventID:    event.ID,
		ClaimToken: event.ClaimToken,
		LastError:  publishErr.Error(),
	})
}

func (d *OutboxDispatcher) incMetric(name string) {
	if d.metrics != nil {
		d.metrics.Inc(name)
	}
}
