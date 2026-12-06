// Command atlasstream runs the API and/or processing worker. The default
// "all" role preserves the single-process developer experience; production
// deployments run separate api and worker roles.
package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/fetachino/atlasstream/internal/api"
	"github.com/fetachino/atlasstream/internal/auth"
	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/connectors"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/engine"
	"github.com/fetachino/atlasstream/internal/failurelab"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/retention"
	"github.com/fetachino/atlasstream/internal/store"
	"github.com/fetachino/atlasstream/internal/version"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "healthcheck":
			target := "http://localhost:8080/ready"
			if len(os.Args) > 2 {
				target = os.Args[2]
			}
			os.Exit(healthcheck(target))
		case "keygen":
			os.Exit(keygen(os.Args[2:]))
		case "migrate-down":
			os.Exit(migrateDown(os.Args[2:]))
		case "geo-import":
			os.Exit(geoImport(os.Args[2:]))
		}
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

// keygen prints a new API key and the hashed record to add to the key file.
// The plaintext token is emitted once and is never stored by the service.
func keygen(args []string) int {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: atlasstream keygen <name> [tenant]")
		return 2
	}
	name := args[0]
	tenant := "default"
	if len(args) > 1 {
		tenant = args[1]
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		fmt.Fprintf(os.Stderr, "keygen: %v\n", err)
		return 1
	}
	token := "atlas_" + base64.RawURLEncoding.EncodeToString(raw)
	record := auth.Key{
		Name:      name,
		Tenant:    tenant,
		SHA256:    auth.Hash(token),
		RateLimit: 20,
		RateBurst: 40,
	}
	out := map[string]any{"token": token, "key": record}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintf(os.Stderr, "keygen: %v\n", err)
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

	needsAPI := cfg.Role != config.RoleWorker
	needsWorker := cfg.Role != config.RoleAPI

	// A worker exposes only health and metrics, so it does not need tenant
	// credentials. Loading the key file only in API processes keeps the secret
	// out of workers and lets credentials rotate independently.
	authenticator := auth.NewNone()
	if needsAPI {
		authenticator, err = auth.Load(auth.Mode(cfg.HTTP.AuthMode), cfg.HTTP.AuthKeysFile)
		if err != nil {
			return fmt.Errorf("authentication: %w", err)
		}
	}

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
	log := logger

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
	if needsAPI {
		for _, tenant := range authenticator.Tenants() {
			if err := db.EnsureTenant(ctx, tenant, tenant); err != nil {
				return fmt.Errorf("provision tenant %q: %w", tenant, err)
			}
		}
	}

	js, err := broker.Connect(ctx, cfg.NATS, log)
	if err != nil {
		return err
	}
	defer js.Close()
	publisher := js.Publisher()

	var ingestSvc *ingest.Service
	if needsAPI || (needsWorker && cfg.Connectors.NWS.Enabled) {
		ingestSvc = ingest.New(db, publisher, metrics, log, cfg.NATS.SubjectPrefix)
	}

	var consumer broker.Consumer
	var processor *engine.Engine
	var lab *failurelab.Controller
	var stopReconciler context.CancelFunc
	if needsWorker {
		consumer, err = js.NewConsumer(ctx, broker.ConsumerOptions{
			Durable:       cfg.NATS.Consumer,
			FilterSubject: domain.RawEventSubject(cfg.NATS.SubjectPrefix, ">"),
			AckWait:       cfg.Engine.AckWait,
			MaxAckPending: cfg.Engine.MaxAckPending,
		})
		if err != nil {
			return fmt.Errorf("jetstream consumer: %w", err)
		}
		defer consumer.Close()

		lab = failurelab.New(cfg.FailureLab, metrics, log)
		processor = engine.New(engine.Config{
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
		processor.SetLease(db, store.ReconcilerLockKey)
		lab.Attach(processor)
		if err := processor.Start(ctx); err != nil {
			return fmt.Errorf("start engine: %w", err)
		}
		reconcileCtx, stop := context.WithCancel(ctx)
		stopReconciler = stop
		go processor.RunReconciler(reconcileCtx)
		go retention.New(cfg.Retention, db, metrics, log).Run(reconcileCtx)
		if cfg.Connectors.NWS.Enabled {
			client := connectors.NewNWSClient(cfg.Connectors.NWS)
			go connectors.NewRunner(cfg.Connectors.NWS, client, ingestSvc, db, metrics, log).Run(reconcileCtx)
		}
	}

	var server *http.Server
	if needsAPI || needsWorker {
		deps := api.Deps{
			Config:     *cfg,
			Store:      db,
			Auth:       authenticator,
			Ingest:     ingestSvc,
			Publisher:  publisher,
			Consumer:   consumer,
			FailureLab: lab,
			Metrics:    metrics,
			Log:        log,
			WorkerOnly: !needsAPI,
		}
		if processor != nil {
			deps.Engine = processor
		}
		handler := api.New(deps)
		server = &http.Server{
			Addr:              cfg.HTTP.Addr,
			Handler:           handler.Handler(),
			ReadTimeout:       cfg.HTTP.ReadTimeout,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      cfg.HTTP.WriteTimeout,
			IdleTimeout:       cfg.HTTP.IdleTimeout,
			MaxHeaderBytes:    1 << 20,
			TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
		}
	}

	var listener net.Listener
	if server != nil {
		// Bind before announcing startup so a port conflict fails the process
		// instead of leaving a healthy-looking supervisor entry with no listener.
		listener, err = net.Listen("tcp", cfg.HTTP.Addr)
		if err != nil {
			return fmt.Errorf("http listen: %w", err)
		}
		defer listener.Close()
	}

	serveErr := make(chan error, 1)
	if server != nil {
		go func() {
			if cfg.HTTP.TLSCertFile != "" {
				serveErr <- server.ServeTLS(listener, cfg.HTTP.TLSCertFile, cfg.HTTP.TLSKeyFile)
				return
			}
			serveErr <- server.Serve(listener)
		}()
	}

	authMode := string(authenticator.Mode())
	if !needsAPI {
		authMode = "not_loaded"
	}
	attrs := []any{
		"version", version.Version,
		"commit", version.Commit,
		"environment", cfg.Env,
		"role", cfg.Role,
		"auth_mode", authMode,
		"workers", cfg.Engine.Workers,
		"queue_depth", cfg.Engine.QueueDepth,
		"failure_lab", cfg.FailureLab.Enabled,
		"tracing", cfg.Observability.TracingEnabled,
	}
	if server != nil {
		attrs = append(attrs, "http_addr", cfg.HTTP.Addr, "tls", cfg.HTTP.TLSCertFile != "")
	}
	log.Info("atlasstream started", attrs...)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	var runErr error
	if server != nil {
		select {
		case err := <-serveErr:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("http server failed", "error", err.Error())
				runErr = fmt.Errorf("http server: %w", err)
			}
		case sig := <-stop:
			log.Info("shutdown signal received", "signal", sig.String())
		}
	} else {
		sig := <-stop
		log.Info("shutdown signal received", "signal", sig.String())
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if server != nil {
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Warn("http shutdown incomplete", "error", err.Error())
		}
	}
	if stopReconciler != nil {
		stopReconciler()
	}
	if processor != nil {
		if err := processor.Shutdown(shutdownCtx); err != nil {
			log.Warn("engine shutdown incomplete", "error", err.Error())
		}
	}
	log.Info("atlasstream stopped")
	return runErr
}

func migrateDown(args []string) int {
	steps := 1
	confirmed := false
	for _, arg := range args {
		switch arg {
		case "--yes":
			confirmed = true
		case "all":
			steps = 1000
		default:
			parsed, err := strconv.Atoi(arg)
			if err != nil || parsed < 1 {
				fmt.Fprintln(os.Stderr, "usage: atlasstream migrate-down [steps|all] --yes")
				return 2
			}
			steps = parsed
		}
	}
	if !confirmed {
		fmt.Fprintln(os.Stderr, "refusing to roll back schema without --yes")
		fmt.Fprintln(os.Stderr, "usage: atlasstream migrate-down [steps|all] --yes")
		return 2
	}
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration: %v\n", err)
		return 1
	}
	log := observability.NewLogger(*cfg, os.Stdout)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := store.Open(ctx, cfg.Database, nil, log)
	if err != nil {
		fmt.Fprintf(os.Stderr, "database: %v\n", err)
		return 1
	}
	defer db.Close()
	rolled, err := db.MigrateDown(ctx, steps)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rollback: %v\n", err)
		return 1
	}
	fmt.Fprintf(os.Stdout, "rolled back %d migration(s): %v\n", len(rolled), rolled)
	return 0
}
