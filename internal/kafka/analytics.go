package kafka

import (
	"audit-service/internal/config"
	"audit-service/internal/model"
	"audit-service/internal/repository"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	kafkaGo "github.com/segmentio/kafka-go"
)

type AnalyticsWorker struct {
	consumer    *Consumer
	statsRepo   *repository.StatsRepository
	cfg         config.Config
	logger      *slog.Logger
	mu          sync.Mutex
	pending     []kafkaGo.Message
	hourlyCounts map[string]map[string]int // user_id -> action -> count
}

func NewAnalyticsWorker(
	cfg config.Config,
	statsRepo *repository.StatsRepository,
	logger *slog.Logger,
) *AnalyticsWorker {
	if logger == nil {
		logger = slog.Default()
	}

	return &AnalyticsWorker{
		consumer:     NewConsumer(cfg, logger),
		statsRepo:    statsRepo,
		cfg:          cfg,
		logger:       logger,
		hourlyCounts: make(map[string]map[string]int),
	}
}

func (w *AnalyticsWorker) Start(ctx context.Context) {
	w.logger.Info("analytics worker started", "config", w.consumer.ConfigSummary(w.cfg))

	go w.consumer.WatchRebalance(ctx)

	ticker := time.NewTicker(w.cfg.AnalyticsInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("analytics worker stopping")
			return

		case <-ticker.C:
			if err := w.flush(ctx); err != nil {
				w.logger.Error("flush failed", "error", err)
			}

		default:
			readCtx, cancel := context.WithTimeout(ctx, time.Second)
			msg, err := w.consumer.ReadMessage(readCtx)
			cancel()

			if err != nil {
				if ctx.Err() != nil {
					return
				}
				continue
			}

			w.processMessage(msg)
		}
	}
}

func (w *AnalyticsWorker) processMessage(msg kafkaGo.Message) {
	var event model.AuditEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		w.logger.Error("invalid message payload", "error", err)
		return
	}

	cutoff := time.Now().Add(-time.Hour)
	if event.CreatedAt.Before(cutoff) {
		w.mu.Lock()
		w.pending = append(w.pending, msg)
		w.mu.Unlock()
		return
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.hourlyCounts[event.UserID] == nil {
		w.hourlyCounts[event.UserID] = make(map[string]int)
	}
	w.hourlyCounts[event.UserID][event.Action]++
	w.pending = append(w.pending, msg)
}

func (w *AnalyticsWorker) flush(ctx context.Context) error {
	w.mu.Lock()
	countsCopy := w.hourlyCounts
	pendingCopy := append([]kafkaGo.Message(nil), w.pending...)
	w.hourlyCounts = make(map[string]map[string]int)
	w.pending = nil
	w.mu.Unlock()

	if len(countsCopy) == 0 {
		return nil
	}

	windowEnd := time.Now()
	windowStart := windowEnd.Add(-time.Hour)

	for userID, actions := range countsCopy {
		if err := w.statsRepo.UpsertBatch(ctx, userID, actions, windowStart, windowEnd); err != nil {
			return err
		}
	}

	w.logger.Info("stats_cache updated",
		"users", len(countsCopy),
		"window_start", windowStart.Format(time.RFC3339),
		"window_end", windowEnd.Format(time.RFC3339),
	)

	if len(pendingCopy) > 0 {
		return w.consumer.Commit(ctx, pendingCopy...)
	}

	return nil
}

func (w *AnalyticsWorker) Close() error {
	return w.consumer.Close()
}
