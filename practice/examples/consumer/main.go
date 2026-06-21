package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/SluKKi/go-practice/pkg/envutil"
	"github.com/SluKKi/go-practice/pkg/sdk"
)

func main() {
	brokerBase := envutil.GetEnv("BROKER_URL", "http://localhost:8080")
	managerBase := envutil.GetEnv("MANAGER_URL", "http://localhost:8081")
	groupID := envutil.GetEnv("GROUP_ID", "default-group")
	topic := envutil.GetEnv("TOPIC", "orders")
	workerID := envutil.GetEnv("CONSUMER_NAME", "consumer-1")

	subscriber := sdk.NewConsumer(brokerBase, managerBase, groupID)

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("[%s] subscribing to topic %q in group %q", workerID, topic, groupID)
		err := subscriber.Subscribe(topic, func(msg string) bool {
			log.Printf("[%s] received: %s", workerID, msg)
			return true
		})
		if err != nil {
			log.Fatalf("[%s] subscribe error: %v", workerID, err)
		}
	}()

	<-shutdownCh
	log.Printf("[%s] stopping", workerID)
}
