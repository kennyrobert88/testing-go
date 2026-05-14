package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/kennyrobert88/go-stream-processing/stream"
	"github.com/kennyrobert88/go-stream-processing/stream/sink"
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
		topic   = flag.String("topic", "orders-input", "Kafka topic to produce to")
		count   = flag.Int("count", 10, "number of messages to produce")
	)
	flag.Parse()

	ctx := context.Background()

	kafkaSink := sink.NewKafkaSink(sink.KafkaSinkConfig{
		Brokers: []string{*brokers},
		Topic:   *topic,
	})

	serde := stream.NewJSONSerde[Order]()
	typedSink := stream.NewMapSink(kafkaSink, serde.Serialize)

	if err := typedSink.Open(ctx); err != nil {
		log.Fatalf("open sink: %v", err)
	}
	defer typedSink.Close(ctx)

	items := []string{"widget", "gadget", "doohickey", "thingamajig", "whatsit"}

	for i := range *count {
		order := Order{
			ID:        fmt.Sprintf("order-%d", i+1),
			Item:      items[i%len(items)],
			Quantity:  (i % 5) + 1,
			Price:     float64((i+1)*10) + 0.99,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		}

		msg := stream.NewMessage(order)
		msg.Key = []byte(order.ID)
		msg.Headers = map[string][]byte{"source": []byte("producer")}

		if err := typedSink.Write(ctx, msg); err != nil {
			log.Fatalf("write error: %v", err)
		}

		log.Printf("produced: %s -> id=%s item=%s", order.ID, order.ID, order.Item)
		time.Sleep(200 * time.Millisecond)
	}

	log.Printf("produced %d messages to topic %s", *count, *topic)
}
