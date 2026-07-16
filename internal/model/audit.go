package model

import "time"

type AuditEvent struct {
	EventID    string         `json:"event_id"`
	UserID     string         `json:"user_id"`
	Action     string         `json:"action"`
	ResourceID string         `json:"resource_id"`
	Meta       map[string]any `json:"meta"`
	CreatedAt  time.Time      `json:"created_at"`
}
