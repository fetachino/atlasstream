// Package api exposes AtlasStream over HTTP with a stable JSON envelope,
// request IDs, rate limiting, metrics, and graceful dependency checks.
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"

	"github.com/fetachino/atlasstream/internal/auth"
	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/engine"
	"github.com/fetachino/atlasstream/internal/failurelab"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/store"
	"github.com/fetachino/atlasstream/internal/version"
)

// Deps is everything the HTTP server needs. Optional fields are nil in tests.
type Deps struct {
	Config     config.Config
	Store      *store.Store
	Auth       *auth.Authenticator
	Ingest     *ingest.Service
	Engine     *engine.Engine
	Publisher  broker.Publisher
	Consumer   broker.Consumer
	FailureLab *failurelab.Controller
	Metrics    *observability.Metrics
	Log        *slog.Logger
	// WorkerOnly exposes health and metrics without the public API surface.
	WorkerOnly bool
}

// Server owns the router and long-lived handler state.
type Server struct {
	deps      Deps
	handler   http.Handler
	startedAt time.Time
	limiter   *ipLimiter
}

// New builds the HTTP handler.
func New(d Deps) *Server {
	if d.Auth == nil {
		d.Auth = auth.NewNone()
	}
	s := &Server{deps: d, startedAt: time.Now().UTC()}
	if d.Config.HTTP.RateLimit > 0 {
		s.limiter = newIPLimiter(d.Config.HTTP.RateLimit, d.Config.HTTP.RateBurst)
	}
	s.handler = s.routes()
	return s
}

// Handler returns the composed HTTP handler.
func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(s.recoverer)
	r.Use(chimw.RequestID)
	// Do not trust X-Forwarded-For from arbitrary clients. The per-IP limiter
	// is a development fallback; production uses per-key buckets.
	r.Use(s.securityHeaders)
	r.Use(s.cors)
	r.Use(s.instrument)
	r.Use(s.failureLabGate)
	r.Use(chimw.Timeout(s.deps.Config.HTTP.RequestTimeout))

	r.Get("/health", s.health)
	r.Get("/ready", s.ready)
	if s.deps.Config.Observability.MetricsEnabled && s.deps.Metrics != nil {
		r.Method(http.MethodGet, "/metrics", s.deps.Metrics.Handler())
	}

	if s.deps.WorkerOnly {
		return r
	}

	r.Route("/api/v1", func(r chi.Router) {
		r.Group(func(r chi.Router) {
			r.Use(s.authenticate)
			if s.limiter != nil || s.deps.Auth.Mode() == auth.ModeAPIKey {
				r.Use(s.rateLimit)
			}
			r.Post("/events", s.createEvent)
			r.Get("/events", s.listEvents)
			r.Get("/events/nearby", s.nearbyEvents)
			r.Get("/events/{id}", s.getEvent)
			r.Get("/areas/affected", s.affectedAreas)
			r.Get("/neighborhoods", s.neighborhoods)
			r.Get("/metrics/summary", s.metricsSummary)
			r.Get("/system/overview", s.overview)
		})

		if s.deps.Config.HTTP.AdminToken != "" {
			r.Route("/admin", func(r chi.Router) {
				r.Use(s.requireAdmin)
				r.Post("/replay", s.replay)
			})
		}
		if s.deps.FailureLab != nil && s.deps.FailureLab.Enabled() {
			r.Group(func(r chi.Router) {
				r.Use(s.requireFailureLab)
				r.Get("/admin/failure-lab", s.failureLabState)
				r.Post("/admin/failure-lab/activate", s.activateFailureLab)
				r.Post("/admin/failure-lab/stop", s.stopFailureLab)
			})
		}
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		s.jsonError(w, r, http.StatusNotFound, "not_found", "route not found", nil)
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		s.jsonError(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed for this route", nil)
	})
	return r
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	s.jsonData(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"version":        version.Get(),
		"uptime_seconds": time.Since(s.startedAt).Seconds(),
	}, nil)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	checks := map[string]string{}
	ready := true
	if s.deps.FailureLab != nil && s.deps.FailureLab.DatabaseUnavailable() {
		checks["database"] = "fault-injected"
		ready = false
	} else if err := s.deps.Store.Ping(ctx); err != nil {
		checks["database"] = "unavailable"
		ready = false
	} else {
		checks["database"] = "ok"
	}
	if s.deps.Consumer != nil {
		if _, err := s.deps.Consumer.Stats(ctx); err != nil {
			checks["jetstream"] = "unavailable"
			ready = false
		} else {
			checks["jetstream"] = "ok"
		}
	}
	if !ready {
		s.jsonError(w, r, http.StatusServiceUnavailable, "not_ready", "one or more dependencies are unavailable", checks)
		return
	}
	s.jsonData(w, http.StatusOK, map[string]any{"status": "ready", "checks": checks}, nil)
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	counts, err := s.deps.Store.StatusCounts(ctx)
	if err != nil {
		s.jsonError(w, r, http.StatusInternalServerError, "store_error", "could not load status counts", nil)
		return
	}
	consumer := map[string]any{"pending": 0, "ack_pending": 0}
	if s.deps.Consumer != nil {
		if stats, err := s.deps.Consumer.Stats(ctx); err == nil {
			consumer = map[string]any{"pending": stats.Pending, "ack_pending": stats.AckPending}
		}
	}
	s.jsonData(w, http.StatusOK, map[string]any{
		"version":             version.Get(),
		"environment":         s.deps.Config.Env,
		"uptime_seconds":      time.Since(s.startedAt).Seconds(),
		"status_counts":       counts,
		"workers":             s.deps.Config.Engine.Workers,
		"queue_capacity":      s.deps.Config.Engine.QueueDepth,
		"max_attempts":        s.deps.Config.Engine.MaxAttempts,
		"consumer":            consumer,
		"failure_lab_enabled": s.deps.Config.FailureLab.Enabled,
	}, nil)
}
