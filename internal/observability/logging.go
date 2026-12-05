// Package observability contains logging, metrics, and tracing setup shared by
// the command line entrypoints.
package observability

import (
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/fetachino/atlasstream/internal/config"
)

// NewLogger builds a structured logger. JSON output is used by default outside
// interactive development; ATLAS_LOG_FORMAT can force text or JSON in any
// environment. ATLAS_LOG_LEVEL overrides the environment-aware default.
func NewLogger(cfg config.Config, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	level := slog.LevelInfo
	switch cfg.Env {
	case config.EnvDevelopment:
		level = slog.LevelDebug
	case config.EnvTest:
		level = slog.LevelWarn
	}
	switch strings.ToLower(cfg.Observability.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	useJSON := cfg.Env != config.EnvDevelopment
	switch strings.ToLower(cfg.Observability.LogFormat) {
	case "json":
		useJSON = true
	case "text":
		useJSON = false
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if useJSON {
		handler = slog.NewJSONHandler(w, opts)
	} else {
		handler = slog.NewTextHandler(w, opts)
	}
	return slog.New(handler).With("service", cfg.Observability.ServiceName, "env", cfg.Env)
}
