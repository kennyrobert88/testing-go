package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/kennyrobert88/go-stream-processing/stream"
	"github.com/kennyrobert88/go-stream-processing/stream/source"
)

type Order struct {
	ID        string  `json:"id"`
	Item      string  `json:"item"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
	Timestamp string  `json:"timestamp"`
}

func main() {
	var (
		brokers = flag.String("brokers", "localhost:9092", "comma-separated Kafka brokers")
		topic   = flag.String("topic", "orders-input", "Kafka topic to consume from")
		groupID = flag.String("group", "test-consumer", "consumer group ID")
		timeout = flag.Duration("timeout", 30*time.Second, "max time to run before stopping")
	)
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	kafkaSrc := source.NewKafkaSource(source.KafkaSourceConfig{
		Brokers: []string{*brokers},
		Topic:   *topic,
		GroupID: *groupID,
	})

	serde := stream.NewJSONSerde[Order]()
	typedSrc := stream.NewMapSource(kafkaSrc, serde.Deserialize)

	if err := typedSrc.Open(ctx); err != nil {
		log.Fatalf("open source: %v", err)
	}
	defer typedSrc.Close(ctx)

	log.Printf("consuming from topic %s (group: %s)", *topic, *groupID)

	timeoutCtx, timeoutCancel := context.WithTimeout(ctx, *timeout)
	defer timeoutCancel()

	var count int
	for {
		msg, err := typedSrc.Read(timeoutCtx)
		if err != nil {
			if err == context.DeadlineExceeded || err == context.Canceled {
				break
			}
			log.Printf("read error (after %d msgs): %v", count, err)
			continue
		}

		count++
		raw, _ := json.Marshal(msg.Value)
		log.Printf("[%d] consumed: id=%s item=%s qty=%d price=%.2f ts=%s raw=%s",
			count, msg.Value.ID, msg.Value.Item, msg.Value.Quantity, msg.Value.Price, msg.Value.Timestamp, string(raw))

		for k, v := range msg.Headers {
			log.Printf("  header: %s=%s", k, string(v))
		}
	}

	fmt.Println()
	log.Printf("consumed %d messages total", count)
}
