package service

import (
	"audit-service/internal/kafka"
	"audit-service/internal/model"
	"audit-service/internal/repository"
	"context"
	"time"
)

type RebuildService struct {
	replayer *kafka.Replayer
	statsRepo *repository.StatsRepository
}

func NewRebuildService(
	replayer *kafka.Replayer,
	statsRepo *repository.StatsRepository,
) *RebuildService {
	return &RebuildService{
		replayer:  replayer,
		statsRepo: statsRepo,
	}
}

func (s *RebuildService) Rebuild(
	ctx context.Context,
	from, to time.Time,
) (model.RebuildStatsResult, error) {
	events, err := s.replayer.Replay(ctx, from, to)
	if err != nil {
		return model.RebuildStatsResult{}, err
	}

	// Группируем по (минута, user, action) — тот же поминутный формат, что пишет
	// worker, чтобы в stats_cache была одна модель хранения, а не смесь окон.
	type bucketKey struct {
		minute time.Time
		userID string
		action string
	}

	counts := make(map[bucketKey]int)
	for _, event := range events {
		minute := event.CreatedAt.Truncate(time.Minute)
		counts[bucketKey{minute: minute, userID: event.UserID, action: event.Action}]++
	}

	// Перегруппируем в minute -> user -> action -> count.
	perMinute := make(map[time.Time]map[string]map[string]int)
	for key, count := range counts {
		if perMinute[key.minute] == nil {
			perMinute[key.minute] = make(map[string]map[string]int)
		}
		if perMinute[key.minute][key.userID] == nil {
			perMinute[key.minute][key.userID] = make(map[string]int)
		}
		perMinute[key.minute][key.userID][key.action] = count
	}

	// Пишем каждую минутную корзину как окно [minute, minute+1m].
	aggregatedRows := 0
	for minute, users := range perMinute {
		for userID, userCounts := range users {
			if err := s.statsRepo.ReplaceWindow(ctx, userID, userCounts, minute, minute.Add(time.Minute)); err != nil {
				return model.RebuildStatsResult{}, err
			}
			aggregatedRows += len(userCounts)
		}
	}

	return model.RebuildStatsResult{
		From:           from.Format(time.RFC3339),
		To:             to.Format(time.RFC3339),
		MessagesRead:   len(events),
		AggregatedRows: aggregatedRows,
	}, nil
}
