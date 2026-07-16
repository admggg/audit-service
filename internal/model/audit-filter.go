package model

import "time"

type AuditFilter struct {
	UserID string
	Action string

	From *time.Time
	To   *time.Time

	Page  int
	Limit int
}
