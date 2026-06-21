package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/SluKKi/go-practice/internal/manager"
	"github.com/SluKKi/go-practice/pkg/envutil"
)

func main() {
	addr := envutil.GetEnv("MANAGER_ADDR", ":8081")
	storageDir := envutil.GetEnv("STORAGE_DIR", "storage")

	offsetRegistry, err := manager.NewOffsetRegistry(storageDir)
	if err != nil {
		log.Fatalf("failed to init offset store: %v", err)
	}

	srv := manager.NewServer(offsetRegistry, storageDir)

	httpSrv := &http.Server{
		Addr:    addr,
		Handler: srv.Handler(),
	}

	go func() {
		log.Printf("manager started at %s (storage: %s)", addr, storageDir)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("manager server error: %v", err)
		}
	}()

	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, syscall.SIGINT, syscall.SIGTERM)
	<-shutdownCh

	log.Println("manager stopping")
	if err := httpSrv.Close(); err != nil {
		log.Printf("manager shutdown error: %v", err)
	}
}
