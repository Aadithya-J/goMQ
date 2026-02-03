package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/Aadithya-J/goMQ/internal/broker"
	"github.com/Aadithya-J/goMQ/internal/server"
)

func main() {
	log.Println("Starting GoMQ Broker...")

	b := broker.NewBroker("./data")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go b.Run(ctx)

	srv := server.NewServer(b, ":5672")

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		log.Println("Received shutdown signal")
		cancel()
		os.Exit(0)
	}()

	if err := srv.Start(); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
