package main

import (
	"fmt"
	"log"
	"time"

	"github.com/SluKKi/go-practice/pkg/envutil"
	"github.com/SluKKi/go-practice/pkg/sdk"
)

func main() {
	brokerBase := envutil.GetEnv("BROKER_URL", "http://localhost:8080")
	topic := envutil.GetEnv("TOPIC", "orders")
	payload := envutil.GetEnv("MESSAGE", fmt.Sprintf("order-%d", time.Now().UnixNano()))

	producer := sdk.NewPublisher(brokerBase)
	if err := producer.Publish(topic, payload); err != nil {
		log.Fatalf("publish failed: %v", err)
	}

	log.Printf("published to topic %q: %s", topic, payload)
}
