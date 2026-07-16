package service

import (
	"audit-service/internal/model"
	"audit-service/internal/repository"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

type AuditService struct {
	repo *repository.AuditRepository
}

func NewAuditService(repo *repository.AuditRepository) *AuditService {
	return &AuditService{repo: repo}
}

func (s *AuditService) Create(ctx context.Context, event model.AuditEvent) (model.AuditEvent, error) {

	if event.UserID == "" {
		return model.AuditEvent{}, errors.New("user_id is required")
	}

	if event.Action == "" {
		return model.AuditEvent{}, errors.New("action is required")
	}

	switch event.Action {
	case "login", "view", "purchase":

	default:
		return model.AuditEvent{}, errors.New("invalid action")
	}

	if event.ResourceID == "" {
		return model.AuditEvent{}, errors.New("resource_id is required")
	}

	if event.EventID == "" {
		event.EventID = uuid.New().String()
	}

	event.CreatedAt = time.Now()

	// Готовим payload, который позже уедет в Kafka.
	payload, err := json.Marshal(event)
	if err != nil {
		return model.AuditEvent{}, err
	}

	// Transactional Outbox: событие и задание на публикацию пишутся в одной
	// транзакции БД (audit_log + outbox). Прямой отправки в Kafka из запроса
	// больше нет, поэтому нет и риска "в БД записано, а в Kafka — нет".
	// Фактическую публикацию делает outbox-relay асинхронно.
	if err := s.repo.Save(ctx, event, payload); err != nil {
		return model.AuditEvent{}, err
	}

	return event, nil
}

func (s *AuditService) Get(
	ctx context.Context,
	filter model.AuditFilter,
) ([]model.AuditEvent, error) {

	return s.repo.Get(ctx, filter)
}
