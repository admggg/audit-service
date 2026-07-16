package service

import (
	"audit-service/internal/model"
	"audit-service/internal/repository"
	"context"
)

type StatsService struct {
	repo *repository.AuditRepository
}

func NewStatsService(repo *repository.AuditRepository) *StatsService {
	return &StatsService{repo: repo}
}

func (s *StatsService) Get(ctx context.Context, filter model.StatsFilter) (model.StatsResponse, error) {
	if filter.GroupBy != "action" && filter.GroupBy != "day" {
		return model.StatsResponse{}, errInvalidGroupBy
	}
	return s.repo.GetStats(ctx, filter)
}

var errInvalidGroupBy = &validationError{"group_by must be action or day"}

type validationError struct {
	msg string
}

func (e *validationError) Error() string { return e.msg }
