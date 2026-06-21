package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/SluKKi/go-practice/internal/broker"
	"github.com/SluKKi/go-practice/pkg/envutil"
)

func main() {
	addr := envutil.GetEnv("BROKER_ADDR", ":8080")
	storageDir := envutil.GetEnv("STORAGE_DIR", "storage")

	logStore, err := broker.NewTopicLogStore(storageDir)
	if err != nil {
		log.Fatalf("failed to init storage: %v", err)
	}
	defer logStore.Close()

	srv := broker.NewServer(logStore)

	httpSrv := &http.Server{
		Addr:    addr,
		Handler: srv.Handler(),
	}

	go func() {
		log.Printf("broker started at %s (storage: %s)", addr, storageDir)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("broker server error: %v", err)
		}
	}()

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, syscall.SIGINT, syscall.SIGTERM)
	<-shutdownCh

	log.Println("broker stopping")
	if err := httpSrv.Close(); err != nil {
		log.Printf("broker shutdown error: %v", err)
	}
}
