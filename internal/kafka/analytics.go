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
	consumer  *Consumer
	statsRepo *repository.StatsRepository
	cfg       config.Config
	logger    *slog.Logger

	mu      sync.Mutex
	pending []kafkaGo.Message
	// buckets хранит поминутные счётчики действий: минута -> user_id -> action -> count.
	// Корзины живут между flush'ами и удаляются, только когда выпадают из
	// последнего часа. Благодаря этому каждый flush агрегирует настоящее
	// скользящее часовое окно, а не только сообщения с прошлого flush.
	buckets map[time.Time]map[string]map[string]int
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
		consumer:  NewConsumer(cfg, logger),
		statsRepo: statsRepo,
		cfg:       cfg,
		logger:    logger,
		buckets:   make(map[time.Time]map[string]map[string]int),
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
			msg, err := w.consumer.FetchMessage(readCtx)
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

// processMessage кладёт событие в корзину его минуты, чтобы позже flush мог
// собрать из корзин скользящее часовое окно.
func (w *AnalyticsWorker) processMessage(msg kafkaGo.Message) {
	var event model.AuditEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		w.logger.Error("invalid message payload", "error", err)
		return
	}

	minute := event.CreatedAt.Truncate(time.Minute)

	w.mu.Lock()
	defer w.mu.Unlock()

	// Запоминаем каждое прочитанное сообщение, чтобы его оффсет закоммитился
	// на следующем flush, даже если событие слишком старое для окна.
	w.pending = append(w.pending, msg)

	if event.CreatedAt.Before(time.Now().Add(-time.Hour)) {
		return
	}

	bucket := w.buckets[minute]
	if bucket == nil {
		bucket = make(map[string]map[string]int)
		w.buckets[minute] = bucket
	}
	if bucket[event.UserID] == nil {
		bucket[event.UserID] = make(map[string]int)
	}
	bucket[event.UserID][event.Action]++
}

// flush снимает поминутные корзины за последний час и сохраняет каждую как
// отдельное минутное окно [minute, minute+1m] в stats_cache — тот же формат,
// что пишет rebuild, поэтому в таблице не смешиваются разные модели агрегатов.
// Оффсеты коммитятся только после успешной записи.
func (w *AnalyticsWorker) flush(ctx context.Context) error {
	windowStart := time.Now().Add(-time.Hour).Truncate(time.Minute)

	w.mu.Lock()
	// 1. Выкидываем корзины, выпавшие из последнего часа.
	for minute := range w.buckets {
		if minute.Before(windowStart) {
			delete(w.buckets, minute)
		}
	}

	// 2. Глубокая копия оставшихся корзин, чтобы писать в БД уже вне блокировки
	// (не держать mutex на время сетевых/дисковых операций).
	snapshot := make(map[time.Time]map[string]map[string]int, len(w.buckets))
	for minute, users := range w.buckets {
		usersCopy := make(map[string]map[string]int, len(users))
		for userID, actions := range users {
			actionsCopy := make(map[string]int, len(actions))
			for action, count := range actions {
				actionsCopy[action] = count
			}
			usersCopy[userID] = actionsCopy
		}
		snapshot[minute] = usersCopy
	}

	pendingCopy := append([]kafkaGo.Message(nil), w.pending...)
	w.pending = nil
	w.mu.Unlock()

	// 3. Пишем каждую минутную корзину как окно [minute, minute+1m].
	// ReplaceWindow перезаписывает окно целиком — повторный flush идемпотентен.
	minuteBuckets := 0
	for minute, users := range snapshot {
		for userID, counts := range users {
			if err := w.statsRepo.ReplaceWindow(ctx, userID, counts, minute, minute.Add(time.Minute)); err != nil {
				return err
			}
			minuteBuckets++
		}
	}

	if minuteBuckets > 0 {
		w.logger.Info("stats_cache updated", "minute_buckets", minuteBuckets)
	}

	// 4. Оффсеты коммитим только после успешной записи агрегатов.
	if len(pendingCopy) > 0 {
		return w.consumer.Commit(ctx, pendingCopy...)
	}

	return nil
}

func (w *AnalyticsWorker) Close() error {
	return w.consumer.Close()
}
