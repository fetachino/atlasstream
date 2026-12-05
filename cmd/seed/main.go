// Command seed loads the Seattle demo dataset. It is idempotent and safe to
// run repeatedly; events are inserted as unpublished rows so the running
// server processes them through the normal pipeline.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/seed"
	"github.com/fetachino/atlasstream/internal/store"
)

func main() {
	events := flag.Int("events", 72, "number of demo events to create")
	flag.Parse()
	if err := run(*events); err != nil {
		fmt.Fprintf(os.Stderr, "seed: %v\n", err)
		os.Exit(1)
	}
}

func run(events int) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := observability.NewLogger(*cfg, os.Stderr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := store.Open(ctx, cfg.Database, nil, log)
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.Migrate(ctx); err != nil {
		return err
	}
	result, err := seed.Apply(ctx, db, events, log)
	if err != nil {
		return err
	}
	fmt.Printf("neighborhoods=%d assets=%d events_created=%d events_skipped=%d\n",
		result.Neighborhoods, result.Assets, result.EventsCreated, result.EventsSkipped)
	fmt.Println("Unpublished seed events are published by the running server reconciler within ATLAS_RECONCILE_INTERVAL.")
	return nil
}
