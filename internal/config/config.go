package config

import (
	"log"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	AppName  string
	HTTPPort string

	PostgresHost     string
	PostgresPort     string
	PostgresUser     string
	PostgresPassword string
	PostgresDB       string

	KafkaBrokers       string
	TopicName          string
	ConsumerGroup      string
	CommitInterval     time.Duration
	MinBytes           int
	MaxBytes           int
	TopicPartitions    int
	AnalyticsInterval  time.Duration
}

func Load() Config {
	if err := godotenv.Load(); err != nil {
		log.Println("no .env file found, using environment variables")
	}

	return Config{
		AppName:            getenv("APP_NAME", "audit-service"),
		HTTPPort:           getenv("HTTP_PORT", "8080"),
		PostgresHost:       getenv("POSTGRES_HOST", "localhost"),
		PostgresPort:       getenv("POSTGRES_PORT", "5432"),
		PostgresUser:       getenv("POSTGRES_USER", "postgres"),
		PostgresPassword:   getenv("POSTGRES_PASSWORD", "postgres"),
		PostgresDB:         getenv("POSTGRES_DB", "audit"),
		KafkaBrokers:       getenv("KAFKA_BROKERS", "localhost:9092"),
		TopicName:          getenv("TOPIC_NAME", "user-actions"),
		ConsumerGroup:      getenv("KAFKA_CONSUMER_GROUP", "analytics-group"),
		CommitInterval:     durationEnv("KAFKA_COMMIT_INTERVAL", 5*time.Second),
		MinBytes:           intEnv("KAFKA_MIN_BYTES", 1),
		MaxBytes:           intEnv("KAFKA_MAX_BYTES", 10*1024*1024),
		TopicPartitions:    intEnv("KAFKA_TOPIC_PARTITIONS", 3),
		AnalyticsInterval:  durationEnv("ANALYTICS_INTERVAL", 5*time.Minute),
	}
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func intEnv(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
