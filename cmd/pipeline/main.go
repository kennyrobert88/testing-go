package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os/signal"
	"strings"
	"syscall"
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
	Total     float64 `json:"total,omitempty"`
	Status    string  `json:"status,omitempty"`
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	logger := stream.NewSlogLogger(slog.LevelInfo)

	kafkaSrc := source.NewKafkaSource(source.KafkaSourceConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders-input",
		GroupID: "pipeline-group",
	})

	kafkaSnk := sink.NewKafkaSink(sink.KafkaSinkConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders-enriched",
	})

	dlqSnk := sink.NewKafkaSink(sink.KafkaSinkConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders-dlq",
	})

	serde := stream.NewJSONSerde[Order]()

	typedSrc := stream.NewMapSource(kafkaSrc, serde.Deserialize)
	typedSnk := stream.NewMapSink(kafkaSnk, serde.Serialize)

	pipeline := stream.NewPipeline(typedSrc, typedSnk).
		WithLogger(logger).
		WithRetryConfig(stream.RetryConfig{
			MaxRetries: 3,
			BaseDelay:  100 * time.Millisecond,
			MaxDelay:   5 * time.Second,
		}).
		WithBackpressure(stream.BackpressureConfig{
			Rate:  1000,
			Burst: 100,
		}).
		WithWorkers(2).
		WithDLQ(stream.NewMapSink(dlqSnk, serde.Serialize))

	pipeline.AddTransform(func(_ context.Context, msg stream.Message[Order]) (stream.Message[Order], error) {
		if msg.Value.Item == "" {
			return stream.Message[Order]{}, fmt.Errorf("empty item")
		}
		return msg, nil
	})

	pipeline.AddTransform(func(_ context.Context, msg stream.Message[Order]) (stream.Message[Order], error) {
		msg.Value.Item = strings.ToUpper(msg.Value.Item)
		msg.Value.Total = msg.Value.Price * float64(msg.Value.Quantity)
		msg.Value.Status = "processed"
		return msg, nil
	})

	log.Println("pipeline running. Press Ctrl+C to stop.")
	if err := pipeline.Run(ctx); err != nil {
		log.Printf("pipeline stopped: %v", err)
	}
}
