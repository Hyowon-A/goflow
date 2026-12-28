package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const reclaimStart = "0-0"

// RedisStreamConsumer is not safe for concurrent ReceiveTask calls.
type RedisStreamConsumer struct {
	config ConsumerConfig
	client *redis.Client

	reclaimCursor string
	nextReclaim   time.Time
}

func NewRedisStreamConsumer(config ConsumerConfig) (*RedisStreamConsumer, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	client := redis.NewClient(&redis.Options{
		Addr: config.Addr,
	})

	if err := ensureRedisStreamConsumerGroup(context.Background(), client, config); err != nil {
		_ = client.Close()
		return nil, err
	}

	return &RedisStreamConsumer{
		config:        config,
		client:        client,
		reclaimCursor: reclaimStart,
	}, nil
}

func ensureRedisStreamConsumerGroup(ctx context.Context, client *redis.Client, config ConsumerConfig) error {
	// Start at 0 so tasks published before the first worker are delivered.
	// An existing group keeps its position (BUSYGROUP).
	err := client.XGroupCreateMkStream(ctx, config.StreamName, config.GroupName, "0").Err()
	if err == nil {
		return nil
	}
	if isRedisConsumerGroupExistsError(err) {
		return nil
	}

	return fmt.Errorf("create redis stream consumer group: %w", err)
}

func isRedisConsumerGroupExistsError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

func (c *RedisStreamConsumer) ReceiveTask(ctx context.Context) (ReceivedTaskMessage, error) {
	if c == nil || c.client == nil {
		return ReceivedTaskMessage{}, ErrInvalidConfig
	}

	reclaimed, err := c.reclaim(ctx)
	if err != nil {
		return ReceivedTaskMessage{}, err
	}
	if reclaimed != nil {
		received, err := c.parse(ctx, *reclaimed)
		received.Reclaimed = true
		return received, err
	}

	streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    c.config.GroupName,
		Consumer: c.config.ConsumerName,
		Streams:  []string{c.config.StreamName, ">"},
		Count:    1, // ReceiveTask returns one message; reading more would strand the rest.
		Block:    c.config.BlockTimeout,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return ReceivedTaskMessage{}, ErrNoMessage
		}
		return ReceivedTaskMessage{}, fmt.Errorf("receive task message: %w", err)
	}
	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return ReceivedTaskMessage{}, ErrNoMessage
	}

	return c.parse(ctx, streams[0].Messages[0])
}

// reclaim returns the next message abandoned by another consumer, or nil. It
// follows the XAUTOCLAIM cursor across calls and rescans every ReclaimIdle/2.
func (c *RedisStreamConsumer) reclaim(ctx context.Context) (*redis.XMessage, error) {
	if c.config.ReclaimIdle == 0 || time.Now().Before(c.nextReclaim) {
		return nil, nil
	}
	for {
		messages, next, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   c.config.StreamName,
			Group:    c.config.GroupName,
			Consumer: c.config.ConsumerName,
			MinIdle:  c.config.ReclaimIdle,
			Start:    c.reclaimCursor,
			Count:    1,
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("reclaim task message: %w", err)
		}
		c.reclaimCursor = next
		if next == reclaimStart {
			c.nextReclaim = time.Now().Add(c.config.ReclaimIdle / 2)
		}
		if len(messages) > 0 {
			return &messages[0], nil
		}
		if next == reclaimStart {
			return nil, nil
		}
	}
}

// parse drops malformed messages, which would otherwise be reclaimed forever.
// Unknown schema versions stay pending for a worker that understands them.
func (c *RedisStreamConsumer) parse(ctx context.Context, message redis.XMessage) (ReceivedTaskMessage, error) {
	received, err := NewReceivedTaskMessage(message.ID, redisMessageFields(message.Values))
	if errors.Is(err, ErrInvalidTaskMessage) {
		slog.ErrorContext(ctx, "invalid_task_message_dropped", slog.String("redis_message_id", message.ID))
		if ackErr := c.AckTask(ctx, message.ID); ackErr != nil {
			return ReceivedTaskMessage{}, ackErr
		}
	}
	return received, err
}

func redisMessageFields(values map[string]interface{}) map[string]string {
	fields := make(map[string]string, len(values))
	for key, value := range values {
		switch typedValue := value.(type) {
		case string:
			fields[key] = typedValue
		case []byte:
			fields[key] = string(typedValue)
		default:
			fields[key] = fmt.Sprint(typedValue)
		}
	}

	return fields
}

func (c *RedisStreamConsumer) AckTask(ctx context.Context, messageID string) error {
	if c == nil || c.client == nil {
		return ErrInvalidConfig
	}
	if strings.TrimSpace(messageID) == "" {
		return ErrInvalidTaskMessage
	}

	if err := c.client.XAck(ctx, c.config.StreamName, c.config.GroupName, messageID).Err(); err != nil {
		return fmt.Errorf("ack task message: %w", err)
	}

	return nil
}

func (c *RedisStreamConsumer) Close() error {
	if c == nil || c.client == nil {
		return nil
	}

	return c.client.Close()
}
