package workflow

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func claimOneOutboxEvent(t *testing.T, repo *PostgresRepository) TaskOutboxEvent {
	t.Helper()
	events, err := repo.ClaimPendingTaskOutboxEvents(context.Background())
	if err != nil {
		t.Fatalf("claim outbox events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected one claimed event, got %#v", events)
	}
	return events[0]
}

func expireOutboxLease(t *testing.T, pool *pgxpool.Pool, eventID string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE task_outbox_events SET lease_expires_at = now() WHERE id = $1`, eventID); err != nil {
		t.Fatalf("expire outbox lease: %v", err)
	}
}

func TestOutboxEventIsReclaimedOnlyAfterLeaseExpires(t *testing.T) {
	pool := workflowClaimTestPool(t)
	seedPendingTaskOutboxEvents(t, pool, 1)
	repo := NewPostgresRepository(pool)
	first := claimOneOutboxEvent(t, repo) // The dispatcher dies here.

	if events, err := repo.ClaimPendingTaskOutboxEvents(context.Background()); err != nil || len(events) != 0 {
		t.Fatalf("expected the leased event to stay claimed, got %#v, %v", events, err)
	}
	expireOutboxLease(t, pool, first.ID)

	second := claimOneOutboxEvent(t, repo)
	if second.ID != first.ID || second.AttemptCount != 2 || second.ClaimToken == first.ClaimToken {
		t.Fatalf("expected a reclaim with a new token, first=%#v second=%#v", first, second)
	}
}

func TestOutboxPreviousOwnerCannotOverwriteNewClaim(t *testing.T) {
	pool := workflowClaimTestPool(t)
	ctx := context.Background()
	seedPendingTaskOutboxEvents(t, pool, 1)
	repo := NewPostgresRepository(pool)
	first := claimOneOutboxEvent(t, repo)
	expireOutboxLease(t, pool, first.ID)
	second := claimOneOutboxEvent(t, repo)

	err := repo.RecordTaskOutboxEventFailure(ctx, RecordTaskOutboxEventFailureInput{EventID: first.ID, ClaimToken: first.ClaimToken, LastError: "late"})
	if !errors.Is(err, ErrTaskOutboxClaimLost) {
		t.Fatalf("expected late failure to lose the claim, got %v", err)
	}
	err = repo.MarkTaskOutboxEventPublished(ctx, MarkTaskOutboxEventPublishedInput{EventID: first.ID, ClaimToken: first.ClaimToken, RedisMessageID: "1-0"})
	if !errors.Is(err, ErrTaskOutboxClaimLost) {
		t.Fatalf("expected late publish to lose the claim, got %v", err)
	}

	if err := repo.MarkTaskOutboxEventPublished(ctx, MarkTaskOutboxEventPublishedInput{EventID: second.ID, ClaimToken: second.ClaimToken, RedisMessageID: "2-0"}); err != nil {
		t.Fatalf("current owner must be able to publish: %v", err)
	}
	assertTaskOutboxEventPublished(t, pool, second.ID, "2-0")
}
