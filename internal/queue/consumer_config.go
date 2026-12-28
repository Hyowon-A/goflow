package queue

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

var defaultConsumerNameCounter uint64

type ConsumerConfig struct {
	Addr         string
	StreamName   string
	GroupName    string
	ConsumerName string
	BlockTimeout time.Duration
	// ReclaimIdle is how long another consumer's message must sit unacknowledged
	// before this one takes it over. Zero disables reclaiming.
	ReclaimIdle time.Duration
}

func DefaultConsumerConfig() ConsumerConfig {
	cfg := DefaultConfig()

	return ConsumerConfig{
		Addr:         cfg.Addr,
		StreamName:   cfg.StreamName,
		GroupName:    "goflow-workers",
		ConsumerName: fmt.Sprintf("worker-%d", atomic.AddUint64(&defaultConsumerNameCounter, 1)),
		BlockTimeout: time.Second,
	}
}

func (c ConsumerConfig) Validate() error {
	if strings.TrimSpace(c.Addr) == "" {
		return ErrInvalidConfig
	}
	if strings.TrimSpace(c.StreamName) == "" {
		return ErrInvalidConfig
	}
	if strings.TrimSpace(c.GroupName) == "" {
		return ErrInvalidConfig
	}
	if strings.TrimSpace(c.ConsumerName) == "" {
		return ErrInvalidConfig
	}
	if c.BlockTimeout <= 0 || c.ReclaimIdle < 0 {
		return ErrInvalidConfig
	}

	return nil
}
