package main

import (
	"audit-service/internal/config"
	"audit-service/internal/database"
	"audit-service/internal/kafka"
	"audit-service/internal/repository"
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	cfg := config.Load()
	logger := slog.Default()

	db, err := database.Connect(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close(context.Background())

	statsRepo := repository.NewStatsRepository(db)
	analyticsWorker := kafka.NewAnalyticsWorker(cfg, statsRepo, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go analyticsWorker.Start(ctx)

	logger.Info("worker started")

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("stopping worker")

	cancel()
	analyticsWorker.Close()

	logger.Info("worker stopped")
}
