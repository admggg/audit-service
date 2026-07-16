package repository

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// OutboxRecord — одна невыгруженная запись из таблицы outbox: то, что нужно
// опубликовать в Kafka.
type OutboxRecord struct {
	ID       int64
	KafkaKey string
	Payload  []byte
}

type OutboxRepository struct {
	db *pgx.Conn
}

func NewOutboxRepository(db *pgx.Conn) *OutboxRepository {
	return &OutboxRepository{db: db}
}

// FetchUnpublished возвращает ещё не опубликованные записи в порядке добавления
// (ORDER BY id), чтобы сохранить очередность событий.
func (r *OutboxRepository) FetchUnpublished(ctx context.Context, limit int) ([]OutboxRecord, error) {
	rows, err := r.db.Query(ctx, `
SELECT id, kafka_key, payload
FROM outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT $1
`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []OutboxRecord
	for rows.Next() {
		var rec OutboxRecord
		if err := rows.Scan(&rec.ID, &rec.KafkaKey, &rec.Payload); err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, rows.Err()
}

// MarkPublished отмечает запись как отправленную в Kafka.
func (r *OutboxRepository) MarkPublished(ctx context.Context, id int64) error {
	_, err := r.db.Exec(ctx, `UPDATE outbox SET published_at = NOW() WHERE id = $1`, id)
	return err
}
