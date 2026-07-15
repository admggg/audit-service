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

	type bucketKey struct {
		userID string
		action string
	}

	buckets := make(map[bucketKey]int)
	for _, event := range events {
		buckets[bucketKey{userID: event.UserID, action: event.Action}]++
	}

	aggregatedRows := 0
	userCounts := make(map[string]map[string]int)
	for key, count := range buckets {
		if userCounts[key.userID] == nil {
			userCounts[key.userID] = make(map[string]int)
		}
		userCounts[key.userID][key.action] = count
	}

	for userID, counts := range userCounts {
		if err := s.statsRepo.ReplaceWindow(ctx, userID, counts, from, to); err != nil {
			return model.RebuildStatsResult{}, err
		}
		aggregatedRows += len(counts)
	}

	return model.RebuildStatsResult{
		From:           from.Format(time.RFC3339),
		To:             to.Format(time.RFC3339),
		MessagesRead:   len(events),
		AggregatedRows: aggregatedRows,
	}, nil
}
