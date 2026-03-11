package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/ilyapanov/hoopmatch/backend/internal/auth"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	app, err := auth.New(ctx)
	if err != nil {
		log.Fatalf("auth: init: %v", err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- app.Run() }()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			log.Fatalf("auth: run: %v", err)
		}
	}
	app.Stop()
}
