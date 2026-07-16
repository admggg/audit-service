package service

import (
	"audit-service/internal/kafka"
	"audit-service/internal/model"
	"audit-service/internal/repository"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type AuditService struct {
	repo     *repository.AuditRepository
	producer *kafka.Producer
}

func NewAuditService(
	repo *repository.AuditRepository,
	producer *kafka.Producer,
) *AuditService {
	return &AuditService{
		repo:     repo,
		producer: producer,
	}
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
		// всё хорошо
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

	// 1. Сохраняем в PostgreSQL
	err := s.repo.Save(ctx, event)
	if err != nil {
		return model.AuditEvent{}, err
	}

	// 2. Подготавливаем сообщение для Kafka
	data, err := json.Marshal(event)
	if err != nil {
		return model.AuditEvent{}, err
	}

	// 3. Отправляем в Kafka
	err = s.producer.Send(
		ctx,
		event.UserID,
		data,
	)
	if err != nil {
		return model.AuditEvent{}, err
	}

	fmt.Println("Kafka event sent!")

	return event, nil
}

func (s *AuditService) Get(
	ctx context.Context,
	filter model.AuditFilter,
) ([]model.AuditEvent, error) {

	return s.repo.Get(ctx, filter)
}
