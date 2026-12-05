// Command atlasstream runs the API, the processing engine, and the
// reconciler in one process. It also provides a healthcheck subcommand used by
// container orchestration.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fetachino/atlasstream/internal/api"
	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/engine"
	"github.com/fetachino/atlasstream/internal/failurelab"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/store"
	"github.com/fetachino/atlasstream/internal/version"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		target := "http://localhost:8080/ready"
		if len(os.Args) > 2 {
			target = os.Args[2]
		}
		os.Exit(healthcheck(target))
	}
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "atlasstream: %v\n", err)
		os.Exit(1)
	}
}

func healthcheck(target string) int {
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(target)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "healthcheck: status %d\n", resp.StatusCode)
		return 1
	}
	return 0
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	logger := observability.NewLogger(*cfg, os.Stdout)
	slog.SetDefault(logger)

	ctx := context.Background()
	shutdownTracing, err := observability.NewTracerProvider(ctx, *cfg)
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(shutdownCtx)
	}()

	metrics := observability.NewMetrics(version.Version)
	log := logger.With("service", cfg.Observability.ServiceName)

	db, err := store.Open(ctx, cfg.Database, metrics, log)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	defer db.Close()
	if applied, err := db.Migrate(ctx); err != nil {
		return fmt.Errorf("migrations: %w", err)
	} else if applied > 0 {
		log.Info("database migrations applied", "count", applied)
	}

	js, err := broker.Connect(ctx, cfg.NATS, log)
	if err != nil {
		return err
	}
	defer js.Close()
	publisher := js.Publisher()

	consumer, err := js.NewConsumer(ctx, broker.ConsumerOptions{
		Durable:       cfg.NATS.Consumer,
		FilterSubject: domain.RawEventSubject(cfg.NATS.SubjectPrefix, ">"),
		AckWait:       cfg.Engine.AckWait,
		MaxAckPending: cfg.Engine.MaxAckPending,
	})
	if err != nil {
		return fmt.Errorf("jetstream consumer: %w", err)
	}
	defer consumer.Close()

	ingestSvc := ingest.New(db, publisher, metrics, log, cfg.NATS.SubjectPrefix)
	lab := failurelab.New(cfg.FailureLab, metrics, log)
	processor := engine.New(engine.Config{
		Workers:            cfg.Engine.Workers,
		QueueDepth:         cfg.Engine.QueueDepth,
		ProcessTimeout:     cfg.Engine.ProcessTimeout,
		MaxAttempts:        cfg.Engine.MaxAttempts,
		RetryBase:          cfg.Engine.RetryBaseDelay,
		RetryMax:           cfg.Engine.RetryMaxDelay,
		WorkerRestartDelay: cfg.Engine.WorkerRestartDelay,
		ReconcileInterval:  cfg.Engine.ReconcileInterval,
		StalePublishAfter:  cfg.Engine.StalePublishAfter,
		SubjectPrefix:      cfg.NATS.SubjectPrefix,
	}, &failurelab.Store{Inner: db, Lab: lab}, consumer, publisher, metrics, log)
	lab.Attach(processor)
	if err := processor.Start(ctx); err != nil {
		return fmt.Errorf("start engine: %w", err)
	}

	reconcileCtx, stopReconciler := context.WithCancel(ctx)
	defer stopReconciler()
	go processor.RunReconciler(reconcileCtx)

	handler := api.New(api.Deps{
		Config:     *cfg,
		Store:      db,
		Ingest:     ingestSvc,
		Engine:     processor,
		Publisher:  publisher,
		Consumer:   consumer,
		FailureLab: lab,
		Metrics:    metrics,
		Log:        log,
	})
	server := &http.Server{
		Addr:         cfg.HTTP.Addr,
		Handler:      handler.Handler(),
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
		IdleTimeout:  cfg.HTTP.IdleTimeout,
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	log.Info("atlasstream started",
		"version", version.Version,
		"commit", version.Commit,
		"environment", cfg.Env,
		"http_addr", cfg.HTTP.Addr,
		"workers", cfg.Engine.Workers,
		"queue_depth", cfg.Engine.QueueDepth,
		"failure_lab", cfg.FailureLab.Enabled,
		"tracing", cfg.Observability.TracingEnabled,
	)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "error", err.Error())
		}
	case sig := <-stop:
		log.Info("shutdown signal received", "signal", sig.String())
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Warn("http shutdown incomplete", "error", err.Error())
	}
	stopReconciler()
	if err := processor.Shutdown(shutdownCtx); err != nil {
		log.Warn("engine shutdown incomplete", "error", err.Error())
	}
	log.Info("atlasstream stopped")
	return nil
}
