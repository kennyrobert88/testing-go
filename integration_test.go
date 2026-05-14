package testing_go

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/kennyrobert88/go-stream-processing/stream"
	"github.com/kennyrobert88/go-stream-processing/stream/sink"
	"github.com/kennyrobert88/go-stream-processing/stream/source"
)

type Order struct {
	ID        string  `json:"id"`
	Item      string  `json:"item"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
	Timestamp string  `json:"timestamp"`
}

func mustGetenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func TestKafkaPublishConsume(t *testing.T) {
	broker := mustGetenv("KAFKA_BROKER", "localhost:9092")
	topic := fmt.Sprintf("test-topic-%d", time.Now().UnixNano())

	t.Logf("broker: %s, topic: %s", broker, topic)

	kafkaSnk := sink.NewKafkaSink(sink.KafkaSinkConfig{
		Brokers: []string{broker},
		Topic:   topic,
	})
	serde := stream.NewJSONSerde[Order]()
	typedSnk := stream.NewMapSink(kafkaSnk, serde.Serialize)

	ctx := context.Background()
	if err := typedSnk.Open(ctx); err != nil {
		t.Fatalf("open sink: %v", err)
	}
	defer typedSnk.Close(ctx)

	orders := []Order{
		{ID: "order-1", Item: "widget", Quantity: 2, Price: 19.99, Timestamp: time.Now().UTC().Format(time.RFC3339)},
		{ID: "order-2", Item: "gadget", Quantity: 1, Price: 49.99, Timestamp: time.Now().UTC().Format(time.RFC3339)},
		{ID: "order-3", Item: "doohickey", Quantity: 5, Price: 9.99, Timestamp: time.Now().UTC().Format(time.RFC3339)},
	}

	for _, order := range orders {
		msg := stream.NewMessage(order)
		msg.Key = []byte(order.ID)
		if err := typedSnk.Write(ctx, msg); err != nil {
			t.Fatalf("write error: %v", err)
		}
		t.Logf("produced: %s", order.ID)
	}
	t.Log("finished producing messages")

	kafkaSrc := source.NewKafkaSource(source.KafkaSourceConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: "test-int-group",
	})
	typedSrc := stream.NewMapSource(kafkaSrc, serde.Deserialize)

	if err := typedSrc.Open(ctx); err != nil {
		t.Fatalf("open source: %v", err)
	}
	defer typedSrc.Close(ctx)

	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	var consumed []Order
	for len(consumed) < len(orders) {
		msg, err := typedSrc.Read(readCtx)
		if err != nil {
			t.Fatalf("read error after %d messages: %v", len(consumed), err)
		}
		consumed = append(consumed, msg.Value)
		t.Logf("consumed: %s", msg.Value.ID)
		_ = msg.Ack(ctx)
	}

	if len(consumed) != len(orders) {
		t.Fatalf("expected %d messages, got %d", len(orders), len(consumed))
	}
	for i, order := range orders {
		if consumed[i].ID != order.ID {
			t.Errorf("msg %d: expected ID %q, got %q", i, order.ID, consumed[i].ID)
		}
	}
}

func TestKafkaPipeline(t *testing.T) {
	broker := mustGetenv("KAFKA_BROKER", "localhost:9092")
	inputTopic := fmt.Sprintf("pipe-input-%d", time.Now().UnixNano())
	outputTopic := fmt.Sprintf("pipe-output-%d", time.Now().UnixNano())

	t.Logf("broker: %s, input: %s, output: %s", broker, inputTopic, outputTopic)

	kafkaSrc := source.NewKafkaSource(source.KafkaSourceConfig{
		Brokers: []string{broker},
		Topic:   inputTopic,
		GroupID: "pipe-int-group",
	})
	kafkaSnk := sink.NewKafkaSink(sink.KafkaSinkConfig{
		Brokers: []string{broker},
		Topic:   outputTopic,
	})
	serde := stream.NewJSONSerde[Order]()

	typedSrc := stream.NewMapSource(kafkaSrc, serde.Deserialize)
	typedSnk := stream.NewMapSink(kafkaSnk, serde.Serialize)

	pipeline := stream.NewPipeline(typedSrc, typedSnk).
		WithWorkers(2)

	pipeCtx, pipeCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer pipeCancel()

	go func() {
		if err := pipeline.Run(pipeCtx); err != nil && err != context.Canceled && err != context.DeadlineExceeded {
			t.Logf("pipeline stopped: %v", err)
		}
	}()

	time.Sleep(2 * time.Second)

	producerSnk := sink.NewKafkaSink(sink.KafkaSinkConfig{
		Brokers: []string{broker},
		Topic:   inputTopic,
	})
	typedProd := stream.NewMapSink(producerSnk, serde.Serialize)
	prodCtx := context.Background()
	if err := typedProd.Open(prodCtx); err != nil {
		t.Fatalf("open producer: %v", err)
	}

	orders := []Order{
		{ID: "p-order-1", Item: "widget", Quantity: 2, Price: 19.99, Timestamp: time.Now().UTC().Format(time.RFC3339)},
		{ID: "p-order-2", Item: "gadget", Quantity: 1, Price: 49.99, Timestamp: time.Now().UTC().Format(time.RFC3339)},
	}
	for _, order := range orders {
		msg := stream.NewMessage(order)
		msg.Key = []byte(order.ID)
		if err := typedProd.Write(prodCtx, msg); err != nil {
			t.Fatalf("produce error: %v", err)
		}
		t.Logf("produced: %s", order.ID)
	}
	typedProd.Close(prodCtx)
	t.Log("finished producing")

	consumerSrc := source.NewKafkaSource(source.KafkaSourceConfig{
		Brokers: []string{broker},
		Topic:   outputTopic,
		GroupID: "pipe-verify-group",
	})
	typedCon := stream.NewMapSource(consumerSrc, serde.Deserialize)
	if err := typedCon.Open(prodCtx); err != nil {
		t.Fatalf("open consumer: %v", err)
	}
	defer typedCon.Close(prodCtx)

	readCtx, readCancel := context.WithTimeout(prodCtx, 15*time.Second)
	defer readCancel()

	var consumed []Order
	for len(consumed) < len(orders) {
		msg, err := typedCon.Read(readCtx)
		if err != nil {
			t.Fatalf("read from output error after %d msgs: %v", len(consumed), err)
		}
		consumed = append(consumed, msg.Value)
		t.Logf("consumed from output: %s", msg.Value.ID)
	}

	if len(consumed) != len(orders) {
		t.Fatalf("expected %d output messages, got %d", len(orders), len(consumed))
	}
}
