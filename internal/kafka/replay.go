package kafka

import (
	"audit-service/internal/config"
	"audit-service/internal/model"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	kafkaGo "github.com/segmentio/kafka-go"
)

type Replayer struct {
	cfg config.Config
}

func NewReplayer(cfg config.Config) *Replayer {
	return &Replayer{cfg: cfg}
}

func (r *Replayer) Replay(
	ctx context.Context,
	from, to time.Time,
) ([]model.AuditEvent, error) {
	conn, err := kafkaGo.DialContext(ctx, "tcp", r.cfg.KafkaBrokers)
	if err != nil {
		return nil, fmt.Errorf("dial kafka: %w", err)
	}
	defer conn.Close()

	partitions, err := conn.ReadPartitions(r.cfg.TopicName)
	if err != nil {
		return nil, fmt.Errorf("read partitions: %w", err)
	}

	var events []model.AuditEvent

	for _, p := range partitions {
		partitionEvents, err := r.readPartition(ctx, p.ID, from, to)
		if err != nil {
			return nil, err
		}
		events = append(events, partitionEvents...)
	}

	return events, nil
}

func (r *Replayer) readPartition(
	ctx context.Context,
	partition int,
	from, to time.Time,
) ([]model.AuditEvent, error) {
	conn, err := kafkaGo.DialLeader(ctx, "tcp", r.cfg.KafkaBrokers, r.cfg.TopicName, partition)
	if err != nil {
		return nil, fmt.Errorf("dial partition %d: %w", partition, err)
	}
	defer conn.Close()

	startOffset, err := conn.ReadOffset(from)
	if err != nil {
		startOffset = kafkaGo.FirstOffset
	}

	// The high watermark at the moment the replay started. Replay only
	// covers events that were already published when it was requested -
	// without this bound, ReadMessage blocks forever on any partition
	// that has nothing left to deliver (e.g. an empty partition, or one
	// whose messages were all consumed), since a live Kafka partition
	// never signals EOF.
	lastOffset, err := conn.ReadLastOffset()
	if err != nil {
		return nil, fmt.Errorf("read last offset partition %d: %w", partition, err)
	}

	if startOffset < 0 {
		// ReadOffset returns -1 when no message at or after "from" exists
		// yet (e.g. from is in the future) - nothing to replay.
		return nil, nil
	}
	if startOffset >= lastOffset {
		return nil, nil
	}

	reader := kafkaGo.NewReader(kafkaGo.ReaderConfig{
		Brokers:   []string{r.cfg.KafkaBrokers},
		Topic:     r.cfg.TopicName,
		Partition: partition,
		MinBytes:  r.cfg.MinBytes,
		MaxBytes:  r.cfg.MaxBytes,
	})
	defer reader.Close()

	if err := reader.SetOffset(startOffset); err != nil {
		return nil, fmt.Errorf("set offset partition %d: %w", partition, err)
	}

	var events []model.AuditEvent

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if err == io.EOF || ctx.Err() != nil {
				break
			}
			return nil, fmt.Errorf("read partition %d: %w", partition, err)
		}

		if msg.Time.After(to) {
			break
		}
		if msg.Time.Before(from) {
			if msg.Offset+1 >= lastOffset {
				break
			}
			continue
		}

		var event model.AuditEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			continue
		}
		if event.CreatedAt.IsZero() {
			event.CreatedAt = msg.Time
		}

		events = append(events, event)

		if msg.Offset+1 >= lastOffset {
			break
		}
	}

	return events, nil
}
