package database

import (
	"context"
	"fmt"

	"audit-service/internal/config"

	"github.com/jackc/pgx/v5"
)

// Connect opens a Postgres connection. Schema migrations are owned by
// golang-migrate (run by the `migrate` service in docker-compose, or
// `make migrate-up`), not by the application, so neither the API nor the
// worker applies migrations at startup.
func Connect(cfg config.Config) (*pgx.Conn, error) {
	dsn := fmt.Sprintf(
		"postgres://%s:%s@%s:%s/%s",
		cfg.PostgresUser,
		cfg.PostgresPassword,
		cfg.PostgresHost,
		cfg.PostgresPort,
		cfg.PostgresDB,
	)

	return pgx.Connect(context.Background(), dsn)
}
