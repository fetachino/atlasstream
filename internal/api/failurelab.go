package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/failurelab"
)

func (s *Server) requireFailureLab(next http.Handler) http.Handler {
	expected := s.deps.Config.FailureLab.Token
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		provided := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if expected == "" || subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			s.jsonError(w, r, http.StatusUnauthorized, "unauthorized", "a valid failure-lab bearer token is required", nil)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// failureLabGate makes injected database faults visible at the API boundary.
// The lab's own control plane stays reachable so an operator can recover.
func (s *Server) failureLabGate(next http.Handler) http.Handler {
	lab := s.deps.FailureLab
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if lab == nil || !lab.Enabled() {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/health" || r.URL.Path == "/ready" || r.URL.Path == "/metrics" ||
			strings.HasPrefix(r.URL.Path, "/api/v1/admin/failure-lab") {
			next.ServeHTTP(w, r)
			return
		}
		if err := lab.RequestError(r.Context()); err != nil {
			w.Header().Set("Retry-After", "2")
			s.jsonError(w, r, http.StatusServiceUnavailable, "database_unavailable", "the database is temporarily unavailable; retry shortly", nil)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type failureLabRequest struct {
	Mode            string  `json:"mode"`
	DurationSeconds float64 `json:"duration_seconds"`
	EventID         string  `json:"event_id"`
	Count           int     `json:"count"`
}

func (s *Server) failureLabState(w http.ResponseWriter, r *http.Request) {
	s.jsonData(w, http.StatusOK, s.deps.FailureLab.State(), map[string]any{
		"modes": failurelab.Modes,
	})
}

func (s *Server) activateFailureLab(w http.ResponseWriter, r *http.Request) {
	var req failureLabRequest
	if err := decodeJSON(w, r, &req, s.deps.Config.HTTP.MaxBodyBytes); err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error(), nil)
		return
	}
	mode, err := failurelab.ParseMode(strings.TrimSpace(req.Mode))
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_mode", err.Error(), map[string]any{"modes": failurelab.Modes})
		return
	}

	switch mode {
	case failurelab.ModeDuplicateDelivery:
		s.activateDuplicateDelivery(w, r, req)
		return
	case failurelab.ModeTrafficSpike:
		s.activateTrafficSpike(w, r, req)
		return
	}

	duration := time.Duration(req.DurationSeconds * float64(time.Second))
	state, err := s.deps.FailureLab.Activate(mode, duration, map[string]any{
		"duration_seconds": req.DurationSeconds,
	})
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, failurelab.ErrInvalidMode) {
			status = http.StatusBadRequest
		}
		s.jsonError(w, r, status, "failure_lab_error", err.Error(), nil)
		return
	}
	s.jsonData(w, http.StatusAccepted, state, nil)
}

func (s *Server) stopFailureLab(w http.ResponseWriter, r *http.Request) {
	s.deps.FailureLab.Stop()
	s.jsonData(w, http.StatusOK, s.deps.FailureLab.State(), nil)
}

func (s *Server) activateDuplicateDelivery(w http.ResponseWriter, r *http.Request, req failureLabRequest) {
	id, err := uuid.Parse(strings.TrimSpace(req.EventID))
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "validation_error", "event_id must be a UUID", nil)
		return
	}
	if s.deps.Publisher == nil {
		s.jsonError(w, r, http.StatusServiceUnavailable, "publish_unavailable", "broker publisher is not configured", nil)
		return
	}
	event, err := s.deps.Store.GetEvent(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			s.jsonError(w, r, http.StatusNotFound, "not_found", "event not found", nil)
			return
		}
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not load event", nil)
		return
	}
	payload, err := json.Marshal(event)
	if err != nil {
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not encode event", nil)
		return
	}
	// A fresh message ID deliberately bypasses JetStream's publish dedupe so
	// the engine sees a real redelivery and has to enforce idempotency.
	err = s.deps.Publisher.Publish(r.Context(), domain.RawEventSubject(s.deps.Config.NATS.SubjectPrefix, event.Type), payload, broker.PublishOptions{
		MsgID: "lab-duplicate-" + uuid.NewString(),
		Headers: map[string]string{
			"event_type":     string(event.Type),
			"schema_version": "1",
			"failure_lab":    "duplicate_delivery",
		},
	})
	if err != nil {
		s.jsonError(w, r, http.StatusBadGateway, "publish_failed", "could not republish event: "+err.Error(), nil)
		return
	}
	state := s.deps.FailureLab.RecordOneShot(failurelab.ModeDuplicateDelivery, map[string]any{
		"event_id": event.ID.String(),
		"subject":  domain.RawEventSubject(s.deps.Config.NATS.SubjectPrefix, event.Type),
	})
	s.jsonData(w, http.StatusAccepted, state, map[string]any{"published": 1})
}

const maxTrafficSpike = 100

func (s *Server) activateTrafficSpike(w http.ResponseWriter, r *http.Request, req failureLabRequest) {
	if s.deps.Ingest == nil {
		s.jsonError(w, r, http.StatusServiceUnavailable, "ingest_unavailable", "ingest service is not configured", nil)
		return
	}
	count := req.Count
	if count <= 0 {
		count = 25
	}
	if count > maxTrafficSpike {
		count = maxTrafficSpike
	}
	now := time.Now().UTC()
	created, duplicates, failed := 0, 0, 0
	var firstErr string
	for i := 0; i < count; i++ {
		eventType := domain.AllEventTypes[i%len(domain.AllEventTypes)]
		input := domain.CreateEventInput{
			Type:        string(eventType),
			Source:      "failure-lab",
			Severity:    1 + i%5,
			Description: fmt.Sprintf("Failure-lab traffic spike sample %d", i+1),
			Latitude:    47.56 + rand.Float64()*0.10,
			Longitude:   -122.38 + rand.Float64()*0.10,
			Attributes: map[string]json.RawMessage{
				"failure_lab": json.RawMessage(`true`),
			},
		}
		result, err := s.deps.Ingest.Ingest(r.Context(), input, now)
		switch {
		case err != nil:
			failed++
			if firstErr == "" {
				firstErr = err.Error()
			}
		case result.Duplicate:
			duplicates++
		case result.Created:
			created++
		}
	}
	state := s.deps.FailureLab.RecordOneShot(failurelab.ModeTrafficSpike, map[string]any{
		"requested": count,
		"created":   created,
		"failed":    failed,
		"source":    "failure-lab",
	})
	status := http.StatusAccepted
	if failed > 0 && created == 0 {
		status = http.StatusServiceUnavailable
	}
	s.jsonData(w, status, state, map[string]any{
		"requested":   count,
		"created":     created,
		"duplicates":  duplicates,
		"failed":      failed,
		"first_error": firstErr,
	})
}
