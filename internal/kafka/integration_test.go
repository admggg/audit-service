//go:build integration

package kafka_test

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"audit-service/internal/config"
	"audit-service/internal/kafka"

	kafkaGo "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// TestProducerConsumer_MessageRoundTrip spins up a real Kafka broker and
// verifies a message produced with Producer (as cmd/api does) is delivered
// to Consumer (as cmd/worker does) with the same key/value, and that the
// offset can be committed - exercising the same code path the running
// services use, not a mock.
func TestProducerConsumer_MessageRoundTrip(t *testing.T) {
	ctx := context.Background()

	kafkaContainer, err := tckafka.Run(ctx,
		"confluentinc/confluent-local:7.5.0",
		tckafka.WithClusterID("audit-service-test"),
	)
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(kafkaContainer); err != nil {
			t.Logf("terminate kafka container: %v", err)
		}
	})

	brokers, err := kafkaContainer.Brokers(ctx)
	if err != nil {
		t.Fatalf("get brokers: %v", err)
	}
	broker := brokers[0]

	const topic = "user-actions-test"
	if err := createTopic(ctx, broker, topic, 3); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	cfg := config.Config{
		KafkaBrokers:   broker,
		TopicName:      topic,
		ConsumerGroup:  "analytics-group-test",
		CommitInterval: time.Second,
		MinBytes:       1,
		MaxBytes:       10 << 20,
	}

	producer := kafka.NewProducer(cfg)
	t.Cleanup(func() { producer.Close() })

	consumer := kafka.NewConsumer(cfg, nil)
	t.Cleanup(func() { consumer.Close() })

	const key = "user-42"
	payload := []byte(`{"user_id":"user-42","action":"login","resource_id":"session-1"}`)

	// Consumer is created with StartOffset: LastOffset (see NewConsumer),
	// same as the real worker: a brand-new consumer group only sees
	// messages produced *after* it finishes joining the group and gets a
	// partition assigned - that join can take a while (rebalance +
	// coordinator election), so we start reading in the background and
	// wait for a real message before publishing, instead of racing a
	// fixed produce-then-consume against an unknown join time.
	type readResult struct {
		msg kafkaGo.Message
		err error
	}
	resultCh := make(chan readResult, 1)

	consumeCtx, cancelConsume := context.WithTimeout(ctx, 90*time.Second)
	defer cancelConsume()

	go func() {
		msg, err := consumer.ReadMessage(consumeCtx)
		resultCh <- readResult{msg: msg, err: err}
	}()

	// Give the consumer group time to join and receive its partition
	// assignment before we publish - otherwise the message can be
	// produced before "latest" is established and the reader will skip
	// it, then block forever waiting for a message that never comes.
	time.Sleep(25 * time.Second)

	produceCtx, cancelProduce := context.WithTimeout(ctx, 30*time.Second)
	defer cancelProduce()
	if err := producer.Send(produceCtx, key, payload); err != nil {
		t.Fatalf("produce message: %v", err)
	}

	var msg kafkaGo.Message
	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("consume message: %v", res.err)
		}
		msg = res.msg
	case <-consumeCtx.Done():
		t.Fatal("timed out waiting to consume message")
	}

	if string(msg.Key) != key {
		t.Errorf("message key = %q, want %q", msg.Key, key)
	}
	if string(msg.Value) != string(payload) {
		t.Errorf("message value = %q, want %q", msg.Value, payload)
	}

	if err := consumer.Commit(context.Background(), msg); err != nil {
		t.Fatalf("commit offset: %v", err)
	}
}

// createTopic creates a topic with the given partition count via the
// cluster controller, mirroring what kafka-init does in docker-compose.
func createTopic(ctx context.Context, broker, topic string, partitions int) error {
	conn, err := kafkaGo.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return err
	}

	controllerAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	controllerConn, err := kafkaGo.DialContext(ctx, "tcp", controllerAddr)
	if err != nil {
		return err
	}
	defer controllerConn.Close()

	return controllerConn.CreateTopics(kafkaGo.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: 1,
	})
}
