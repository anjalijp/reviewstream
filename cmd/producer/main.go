package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/anjalijp/reviewstream/internal/config"
	"github.com/anjalijp/reviewstream/internal/logging"
	"github.com/anjalijp/reviewstream/internal/producer"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	log := logging.New("producer", cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := producer.Run(ctx, cfg, log); err != nil {
		log.Error("producer exited with error", "err", err)
		os.Exit(1)
	}
}
