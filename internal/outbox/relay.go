package outbox

import (
	"context"
	"log/slog"
	"time"

	"audit-service/internal/kafka"
	"audit-service/internal/repository"
)

// Relay периодически вычитывает неопубликованные строки из outbox и публикует
// их в Kafka, помечая успешные как отправленные. Это вторая половина паттерна
// Transactional Outbox: она гарантирует, что всё записанное в БД рано или
// поздно попадёт в Kafka (семантика at-least-once).
type Relay struct {
	repo     *repository.OutboxRepository
	producer *kafka.Producer
	logger   *slog.Logger
	interval time.Duration
	batch    int
}

func NewRelay(repo *repository.OutboxRepository, producer *kafka.Producer, logger *slog.Logger) *Relay {
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		repo:     repo,
		producer: producer,
		logger:   logger,
		interval: time.Second,
		batch:    100,
	}
}

func (r *Relay) Start(ctx context.Context) {
	r.logger.Info("outbox relay started")

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("outbox relay stopping")
			return
		case <-ticker.C:
			if err := r.publishBatch(ctx); err != nil {
				r.logger.Error("outbox publish failed", "error", err)
			}
		}
	}
}

func (r *Relay) publishBatch(ctx context.Context) error {
	records, err := r.repo.FetchUnpublished(ctx, r.batch)
	if err != nil {
		return err
	}

	for _, rec := range records {
		if err := r.producer.Send(ctx, rec.KafkaKey, rec.Payload); err != nil {
			// Останавливаемся на первой ошибке: непроведённые строки останутся
			// в outbox и будут повторены на следующем тике. Так сохраняется
			// порядок событий (мы не перепрыгиваем через застрявшую строку).
			return err
		}
		if err := r.repo.MarkPublished(ctx, rec.ID); err != nil {
			return err
		}
	}

	if len(records) > 0 {
		r.logger.Info("outbox relayed", "count", len(records))
	}
	return nil
}
