package repository

import (
	"audit-service/internal/model"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type AuditRepository struct {
	db *pgx.Conn
}

func NewAuditRepository(db *pgx.Conn) *AuditRepository {
	return &AuditRepository{db: db}
}

// Save записывает событие в audit_log и задание на публикацию в outbox в ОДНОЙ
// транзакции. Либо фиксируются обе вставки, либо ни одной — это ядро паттерна
// Transactional Outbox: рассинхрон между БД и тем, что уйдёт в Kafka, исключён.
func (r *AuditRepository) Save(ctx context.Context, event model.AuditEvent, payload []byte) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	// Rollback после успешного Commit — no-op, поэтому defer безопасен: если
	// Commit не дошёл (паника/ранний return), транзакция гарантированно откатится.
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(
		ctx,
		`
		INSERT INTO audit_log
		(event_id, user_id, action, resource_id, meta, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		`,
		event.EventID,
		event.UserID,
		event.Action,
		event.ResourceID,
		event.Meta,
		event.CreatedAt,
	); err != nil {
		return err
	}

	if _, err := tx.Exec(
		ctx,
		`INSERT INTO outbox (event_id, kafka_key, payload) VALUES ($1, $2, $3)`,
		event.EventID,
		event.UserID,
		payload,
	); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (r *AuditRepository) Get(
	ctx context.Context,
	filter model.AuditFilter,
) ([]model.AuditEvent, error) {
	query := `
SELECT event_id, user_id, action, resource_id, meta, created_at
FROM audit_log
`

	var conditions []string
	var args []any
	argPos := 1

	if filter.UserID != "" {
		conditions = append(conditions, fmt.Sprintf("user_id = $%d", argPos))
		args = append(args, filter.UserID)
		argPos++
	}

	if filter.Action != "" {
		conditions = append(conditions, fmt.Sprintf("action = $%d", argPos))
		args = append(args, filter.Action)
		argPos++
	}

	if filter.From != nil {
		conditions = append(conditions, fmt.Sprintf("created_at >= $%d", argPos))
		args = append(args, *filter.From)
		argPos++
	}

	if filter.To != nil {
		conditions = append(conditions, fmt.Sprintf("created_at <= $%d", argPos))
		args = append(args, *filter.To)
		argPos++
	}

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}

	query += " ORDER BY created_at DESC"

	if filter.Page <= 0 {
		filter.Page = 1
	}
	if filter.Limit <= 0 {
		filter.Limit = 50
	}

	offset := (filter.Page - 1) * filter.Limit
	query += fmt.Sprintf(" LIMIT $%d OFFSET $%d", argPos, argPos+1)
	args = append(args, filter.Limit, offset)

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []model.AuditEvent
	for rows.Next() {
		var event model.AuditEvent
		if err := rows.Scan(
			&event.EventID,
			&event.UserID,
			&event.Action,
			&event.ResourceID,
			&event.Meta,
			&event.CreatedAt,
		); err != nil {
			return nil, err
		}
		events = append(events, event)
	}

	return events, rows.Err()
}

// GetStats aggregates audit events from PostgreSQL.
// Alternative: K Streams / ksqlDB could consume user-actions topic and
// maintain materialized views (e.g. COUNT BY action, tumble window 1 DAY)
// without hitting PostgreSQL on every stats request.
func (r *AuditRepository) GetStats(
	ctx context.Context,
	filter model.StatsFilter,
) (model.StatsResponse, error) {
	var query string

	switch filter.GroupBy {
	case "day":
		query = `
SELECT to_char(date_trunc('day', created_at AT TIME ZONE 'UTC'), 'YYYY-MM-DD') AS key,
       COUNT(*)::int AS count
FROM audit_log
`
	case "action":
		query = `
SELECT action AS key, COUNT(*)::int AS count
FROM audit_log
`
	default:
		return model.StatsResponse{}, fmt.Errorf("group_by must be action or day")
	}

	var conditions []string
	var args []any
	argPos := 1

	if filter.UserID != "" {
		conditions = append(conditions, fmt.Sprintf("user_id = $%d", argPos))
		args = append(args, filter.UserID)
		argPos++
	}

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}

	switch filter.GroupBy {
	case "day":
		query += " GROUP BY date_trunc('day', created_at AT TIME ZONE 'UTC') ORDER BY key"
	case "action":
		query += " GROUP BY action ORDER BY key"
	}

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return model.StatsResponse{}, err
	}
	defer rows.Close()

	var data []model.StatsEntry
	for rows.Next() {
		var entry model.StatsEntry
		if err := rows.Scan(&entry.Key, &entry.Count); err != nil {
			return model.StatsResponse{}, err
		}
		data = append(data, entry)
	}

	if data == nil {
		data = []model.StatsEntry{}
	}

	return model.StatsResponse{
		GroupBy: filter.GroupBy,
		Data:    data,
	}, rows.Err()
}

type StatsRepository struct {
	db *pgx.Conn
}

func NewStatsRepository(db *pgx.Conn) *StatsRepository {
	return &StatsRepository{db: db}
}

func (r *StatsRepository) UpsertBatch(
	ctx context.Context,
	userID string,
	counts map[string]int,
	windowStart, windowEnd time.Time,
) error {
	for action, count := range counts {
		if count == 0 {
			continue
		}
		_, err := r.db.Exec(ctx, `
INSERT INTO stats_cache (user_id, action, count, window_start, window_end, updated_at)
VALUES ($1, $2, $3, $4, $5, NOW())
ON CONFLICT (user_id, action, window_start, window_end)
DO UPDATE SET count = stats_cache.count + EXCLUDED.count, updated_at = NOW()
`, userID, action, count, windowStart, windowEnd)
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *StatsRepository) ReplaceWindow(
	ctx context.Context,
	userID string,
	counts map[string]int,
	windowStart, windowEnd time.Time,
) error {
	_, err := r.db.Exec(ctx, `
DELETE FROM stats_cache
WHERE user_id = $1 AND window_start = $2 AND window_end = $3
`, userID, windowStart, windowEnd)
	if err != nil {
		return err
	}

	return r.UpsertBatch(ctx, userID, counts, windowStart, windowEnd)
}
