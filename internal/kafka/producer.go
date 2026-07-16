package kafka

import (
	"audit-service/internal/config"
	"context"

	kafkaGo "github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafkaGo.Writer
}

func NewProducer(cfg config.Config) *Producer {
	return &Producer{
		writer: &kafkaGo.Writer{
			Addr:                   kafkaGo.TCP(cfg.KafkaBrokers),
			Topic:                  cfg.TopicName,
			Balancer:               &kafkaGo.Hash{},
			AllowAutoTopicCreation: false,
		},
	}
}

func (p *Producer) Send(ctx context.Context, key string, value []byte) error {
	return p.writer.WriteMessages(ctx, kafkaGo.Message{
		Key:   []byte(key),
		Value: value,
	})
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
