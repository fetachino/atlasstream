// Package config loads AtlasStream configuration from the process environment.
// Environment variables are the only configuration source; a .env file is
// loaded for local development when present, without overriding real values.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Environment names accepted by Config validation.
const (
	EnvDevelopment = "development"
	EnvTest        = "test"
	EnvStaging     = "staging"
	EnvProduction  = "production"
)

// Config is the fully resolved application configuration.
type Config struct {
	Env             string
	HTTP            HTTP
	Database        Database
	NATS            NATS
	Engine          Engine
	FailureLab      FailureLab
	Observability   Observability
	ShutdownTimeout time.Duration
}

// HTTP holds the API server settings.
type HTTP struct {
	Addr           string
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	IdleTimeout    time.Duration
	RequestTimeout time.Duration
	MaxBodyBytes   int64
	RateLimit      float64
	RateBurst      int
	CORSOrigins    []string
	AdminToken     string
}

// Database holds PostgreSQL connection pool settings.
type Database struct {
	URL            string
	MaxConns       int32
	MinConns       int32
	ConnectTimeout time.Duration
}

// NATS holds JetStream connection and stream settings.
type NATS struct {
	URL           string
	Stream        string
	DLQStream     string
	SubjectPrefix string
	Consumer      string
	Duplicates    time.Duration
	MaxAge        time.Duration
	MaxBytes      int64
	ConnectWait   time.Duration
}

// Engine holds worker pool and processing settings.
type Engine struct {
	Workers            int
	QueueDepth         int
	ProcessTimeout     time.Duration
	MaxAttempts        int
	RetryBaseDelay     time.Duration
	RetryMaxDelay      time.Duration
	AckWait            time.Duration
	MaxAckPending      int
	ReconcileInterval  time.Duration
	StalePublishAfter  time.Duration
	WorkerRestartDelay time.Duration
}

// FailureLab holds fault-injection settings. The lab is disabled by default
// and cannot be enabled in a production environment.
type FailureLab struct {
	Enabled bool
	Token   string
}

// Observability holds logging, metrics, and tracing settings. Empty log values
// select the environment-aware defaults used by observability.NewLogger.
type Observability struct {
	LogLevel       string
	LogFormat      string
	MetricsEnabled bool
	TracingEnabled bool
	OTLPEndpoint   string
	ServiceName    string
}

// Load reads configuration from the environment, optionally populating it
// from a .env file for local development.
func Load() (*Config, error) {
	if path := os.Getenv("ATLAS_ENV_FILE"); path != "" {
		if err := loadDotEnv(path); err != nil {
			return nil, fmt.Errorf("load env file: %w", err)
		}
	} else if err := loadDotEnv(".env"); err != nil {
		return nil, fmt.Errorf("load .env: %w", err)
	}

	return FromEnv(os.LookupEnv)
}

// FromEnv builds a Config from the given lookup function. It is exported so
// tests can exercise configuration parsing without touching the process
// environment.
func FromEnv(get func(string) (string, bool)) (*Config, error) {
	p := &parser{get: get}
	cfg := &Config{
		Env: p.str("ATLAS_ENV", EnvDevelopment),
		HTTP: HTTP{
			Addr:           p.str("ATLAS_HTTP_ADDR", ":8080"),
			ReadTimeout:    p.duration("ATLAS_READ_TIMEOUT", 10*time.Second),
			WriteTimeout:   p.duration("ATLAS_WRITE_TIMEOUT", 30*time.Second),
			IdleTimeout:    p.duration("ATLAS_IDLE_TIMEOUT", 90*time.Second),
			RequestTimeout: p.duration("ATLAS_REQUEST_TIMEOUT", 20*time.Second),
			MaxBodyBytes:   p.int64("ATLAS_MAX_BODY_BYTES", 1<<20),
			RateLimit:      p.float("ATLAS_RATE_LIMIT_PER_SECOND", 200),
			RateBurst:      p.int("ATLAS_RATE_LIMIT_BURST", 400),
			CORSOrigins:    p.list("ATLAS_CORS_ALLOWED_ORIGINS", []string{"http://localhost:5173", "http://localhost:4173", "http://localhost:3000"}),
			AdminToken:     p.str("ATLAS_ADMIN_TOKEN", ""),
		},
		Database: Database{
			URL:            p.str("ATLAS_DATABASE_URL", "postgres://atlas:atlas@localhost:5432/atlasstream?sslmode=disable"),
			MaxConns:       int32(p.int("ATLAS_DB_MAX_CONNS", 20)),
			MinConns:       int32(p.int("ATLAS_DB_MIN_CONNS", 2)),
			ConnectTimeout: p.duration("ATLAS_DB_CONNECT_TIMEOUT", 5*time.Second),
		},
		NATS: NATS{
			URL:           p.str("ATLAS_NATS_URL", "nats://localhost:4222"),
			Stream:        p.str("ATLAS_NATS_STREAM", "ATLAS_EVENTS"),
			DLQStream:     p.str("ATLAS_NATS_DLQ_STREAM", "ATLAS_DEAD_LETTERS"),
			SubjectPrefix: p.str("ATLAS_NATS_SUBJECT_PREFIX", "events"),
			Consumer:      p.str("ATLAS_NATS_CONSUMER", "atlas-processor"),
			Duplicates:    p.duration("ATLAS_NATS_DUPLICATE_WINDOW", 10*time.Minute),
			MaxAge:        p.duration("ATLAS_NATS_MAX_AGE", 7*24*time.Hour),
			MaxBytes:      p.int64("ATLAS_NATS_MAX_BYTES", 1<<30),
			ConnectWait:   p.duration("ATLAS_NATS_CONNECT_WAIT", 10*time.Second),
		},
		Engine: Engine{
			Workers:            p.int("ATLAS_WORKERS", 8),
			QueueDepth:         p.int("ATLAS_QUEUE_DEPTH", 256),
			ProcessTimeout:     p.duration("ATLAS_PROCESS_TIMEOUT", 15*time.Second),
			MaxAttempts:        p.int("ATLAS_MAX_ATTEMPTS", 5),
			RetryBaseDelay:     p.duration("ATLAS_RETRY_BASE_DELAY", 500*time.Millisecond),
			RetryMaxDelay:      p.duration("ATLAS_RETRY_MAX_DELAY", 30*time.Second),
			AckWait:            p.duration("ATLAS_ACK_WAIT", 30*time.Second),
			MaxAckPending:      p.int("ATLAS_MAX_ACK_PENDING", 1024),
			ReconcileInterval:  p.duration("ATLAS_RECONCILE_INTERVAL", 30*time.Second),
			StalePublishAfter:  p.duration("ATLAS_STALE_PUBLISH_AFTER", 10*time.Second),
			WorkerRestartDelay: p.duration("ATLAS_WORKER_RESTART_DELAY", 250*time.Millisecond),
		},
		FailureLab: FailureLab{
			Enabled: p.bool("ATLAS_FAILURE_LAB_ENABLED", false),
			Token:   p.str("ATLAS_FAILURE_LAB_TOKEN", ""),
		},
		Observability: Observability{
			LogLevel:       p.str("ATLAS_LOG_LEVEL", ""),
			LogFormat:      p.str("ATLAS_LOG_FORMAT", ""),
			MetricsEnabled: p.bool("ATLAS_METRICS_ENABLED", true),
			TracingEnabled: p.bool("ATLAS_TRACING_ENABLED", false),
			OTLPEndpoint:   p.str("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
			ServiceName:    p.str("OTEL_SERVICE_NAME", "atlasstream"),
		},
		ShutdownTimeout: p.duration("ATLAS_SHUTDOWN_TIMEOUT", 20*time.Second),
	}

	if err := p.err(); err != nil {
		return nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) validate() error {
	var errs []error
	switch c.Env {
	case EnvDevelopment, EnvTest, EnvStaging, EnvProduction:
	default:
		errs = append(errs, errors.New("ATLAS_ENV must be one of development, test, staging, production"))
	}
	if c.HTTP.Addr == "" {
		errs = append(errs, errors.New("ATLAS_HTTP_ADDR must not be empty"))
	}
	if c.Database.URL == "" {
		errs = append(errs, errors.New("ATLAS_DATABASE_URL must not be empty"))
	}
	if c.Database.MaxConns < 1 || c.Database.MinConns < 0 || c.Database.MinConns > c.Database.MaxConns {
		errs = append(errs, errors.New("database pool sizes are invalid"))
	}
	if c.Engine.Workers < 1 || c.Engine.Workers > 1024 {
		errs = append(errs, errors.New("ATLAS_WORKERS must be between 1 and 1024"))
	}
	if c.Engine.QueueDepth < 1 || c.Engine.QueueDepth > 1<<16 {
		errs = append(errs, errors.New("ATLAS_QUEUE_DEPTH must be between 1 and 65536"))
	}
	if c.Engine.MaxAttempts < 1 || c.Engine.MaxAttempts > 32 {
		errs = append(errs, errors.New("ATLAS_MAX_ATTEMPTS must be between 1 and 32"))
	}
	if c.Engine.RetryBaseDelay <= 0 || c.Engine.RetryMaxDelay < c.Engine.RetryBaseDelay {
		errs = append(errs, errors.New("retry delays must be positive and ATLAS_RETRY_MAX_DELAY must be >= ATLAS_RETRY_BASE_DELAY"))
	}
	if c.Engine.ProcessTimeout <= 0 || c.Engine.AckWait <= 0 {
		errs = append(errs, errors.New("processing and ack timeouts must be positive"))
	}
	if c.Engine.MaxAckPending < c.Engine.Workers {
		errs = append(errs, errors.New("ATLAS_MAX_ACK_PENDING must be >= ATLAS_WORKERS"))
	}
	if c.HTTP.MaxBodyBytes < 1024 || c.HTTP.MaxBodyBytes > 64<<20 {
		errs = append(errs, errors.New("ATLAS_MAX_BODY_BYTES must be between 1KiB and 64MiB"))
	}
	if c.HTTP.RateLimit < 0 || c.HTTP.RateBurst < 0 {
		errs = append(errs, errors.New("rate limit values must not be negative"))
	}
	for _, origin := range c.HTTP.CORSOrigins {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme == "" || u.Host == "" {
			errs = append(errs, fmt.Errorf("invalid CORS origin %q", origin))
		}
	}
	if c.FailureLab.Enabled && c.Env == EnvProduction {
		errs = append(errs, errors.New("ATLAS_FAILURE_LAB_ENABLED must not be set in production"))
	}
	if c.FailureLab.Enabled && c.FailureLab.Token == "" {
		errs = append(errs, errors.New("ATLAS_FAILURE_LAB_TOKEN is required when the failure lab is enabled"))
	}
	switch strings.ToLower(c.Observability.LogLevel) {
	case "", "debug", "info", "warn", "error":
	default:
		errs = append(errs, errors.New("ATLAS_LOG_LEVEL must be one of debug, info, warn, error"))
	}
	switch strings.ToLower(c.Observability.LogFormat) {
	case "", "auto", "text", "json":
	default:
		errs = append(errs, errors.New("ATLAS_LOG_FORMAT must be one of auto, text, json"))
	}
	if c.HTTP.AdminToken != "" && len(c.HTTP.AdminToken) < 16 {
		errs = append(errs, errors.New("ATLAS_ADMIN_TOKEN must be at least 16 characters"))
	}
	return errors.Join(errs...)
}

type parser struct {
	get  func(string) (string, bool)
	errs []error
}

func (p *parser) str(key, def string) string {
	if v, ok := p.get(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func (p *parser) int(key string, def int) int {
	v, ok := p.get(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return n
}

func (p *parser) int64(key string, def int64) int64 {
	v, ok := p.get(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return n
}

func (p *parser) float(key string, def float64) float64 {
	v, ok := p.get(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return f
}

func (p *parser) bool(key string, def bool) bool {
	v, ok := p.get(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return b
}

func (p *parser) duration(key string, def time.Duration) time.Duration {
	v, ok := p.get(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return d
}

func (p *parser) list(key string, def []string) []string {
	v, ok := p.get(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func (p *parser) err() error {
	return errors.Join(p.errs...)
}
