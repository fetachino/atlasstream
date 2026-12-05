// Package observability contains logging, metrics, and tracing setup shared by
// the command line entrypoints.
package observability

import (
	"io"
	"log/slog"
	"os"

	"github.com/fetachino/atlasstream/internal/config"
)

// NewLogger builds a structured logger. JSON output is used everywhere except
// interactive development, where text output is easier to read.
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
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if cfg.Env == config.EnvDevelopment {
		handler = slog.NewTextHandler(w, opts)
	} else {
		handler = slog.NewJSONHandler(w, opts)
	}
	return slog.New(handler).With("service", cfg.Observability.ServiceName, "env", cfg.Env)
}
