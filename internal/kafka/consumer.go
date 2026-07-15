package kafka

import (
	"audit-service/internal/config"
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	kafkaGo "github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader         *kafkaGo.Reader
	logger         *slog.Logger
	mu             sync.Mutex
	assigned       map[int]struct{}
	lastRebalances int64
}

func NewConsumer(cfg config.Config, logger *slog.Logger) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}

	return &Consumer{
		reader: kafkaGo.NewReader(kafkaGo.ReaderConfig{
			Brokers:        []string{cfg.KafkaBrokers},
			GroupID:        cfg.ConsumerGroup,
			Topic:          cfg.TopicName,
			MinBytes:       cfg.MinBytes,
			MaxBytes:       cfg.MaxBytes,
			CommitInterval: cfg.CommitInterval,
			StartOffset:    kafkaGo.LastOffset,
		}),
		logger:   logger,
		assigned: make(map[int]struct{}),
	}
}

func (c *Consumer) ReadMessage(ctx context.Context) (kafkaGo.Message, error) {
	c.checkRebalance()

	msg, err := c.reader.ReadMessage(ctx)
	if err != nil {
		return kafkaGo.Message{}, err
	}

	c.trackPartition(msg.Partition)

	c.logger.Info("message received",
		"key", string(msg.Key),
		"partition", msg.Partition,
		"offset", msg.Offset,
	)

	return msg, nil
}

func (c *Consumer) Commit(ctx context.Context, msgs ...kafkaGo.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	if err := c.reader.CommitMessages(ctx, msgs...); err != nil {
		return err
	}
	c.logger.Info("offsets committed manually", "count", len(msgs))
	return nil
}

func (c *Consumer) trackPartition(partition int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.assigned[partition]; ok {
		return
	}

	c.assigned[partition] = struct{}{}
	c.logger.Info("partition assigned", "partition", partition)
}

func (c *Consumer) checkRebalance() {
	stats := c.reader.Stats()
	if stats.Rebalances <= c.lastRebalances {
		return
	}

	c.mu.Lock()
	if len(c.assigned) > 0 {
		revoked := make([]int, 0, len(c.assigned))
		for p := range c.assigned {
			revoked = append(revoked, p)
		}
		c.logger.Info("partitions revoked", "partitions", revoked)
		c.assigned = make(map[int]struct{})
	}
	c.mu.Unlock()

	c.logger.Info("consumer group rebalanced", "total_rebalances", stats.Rebalances)
	c.lastRebalances = stats.Rebalances
}

func (c *Consumer) WatchRebalance(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.checkRebalance()
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func (c *Consumer) ConfigSummary(cfg config.Config) string {
	return fmt.Sprintf("group=%s topic=%s commit_interval=%s",
		cfg.ConsumerGroup, cfg.TopicName, cfg.CommitInterval)
}
