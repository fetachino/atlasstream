package api

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/store"
)

func (s *Server) requireAdmin(next http.Handler) http.Handler {
	expected := s.deps.Config.HTTP.AdminToken
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		provided := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if expected == "" || subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			s.jsonError(w, r, http.StatusUnauthorized, "unauthorized", "a valid admin bearer token is required", nil)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type replayRequest struct {
	EventIDs []string   `json:"event_ids"`
	Types    []string   `json:"types"`
	Since    *time.Time `json:"since"`
	Until    *time.Time `json:"until"`
	Limit    int        `json:"limit"`
}

// replay resets stored events and republishes them through the normal pipeline.
// It is idempotent: a replayed event is processed again only after its
// enrichment was cleared inside the same transaction that selected it.
func (s *Server) replay(w http.ResponseWriter, r *http.Request) {
	var req replayRequest
	if r.ContentLength != 0 {
		if err := decodeJSON(w, r, &req, s.deps.Config.HTTP.MaxBodyBytes); err != nil {
			s.jsonError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error(), nil)
			return
		}
	}
	filter := store.ReplayFilter{EventIDs: req.EventIDs, Since: req.Since, Until: req.Until, Limit: req.Limit}
	for _, raw := range req.Types {
		t, err := domain.ParseEventType(raw)
		if err != nil {
			s.jsonError(w, r, http.StatusBadRequest, "validation_error", err.Error(), nil)
			return
		}
		filter.Types = append(filter.Types, t)
	}
	if s.deps.Publisher == nil {
		s.jsonError(w, r, http.StatusServiceUnavailable, "publish_unavailable", "broker publisher is not configured", nil)
		return
	}

	events, err := s.deps.Store.PrepareReplay(r.Context(), filter)
	if err != nil {
		s.deps.Log.Error("replay preparation failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not prepare replay", nil)
		return
	}

	published, failed := 0, 0
	prefix := s.deps.Config.NATS.SubjectPrefix
	for _, event := range events {
		payload, err := json.Marshal(event)
		if err != nil {
			failed++
			continue
		}
		err = s.deps.Publisher.Publish(r.Context(), domain.RawEventSubject(prefix, event.Type), payload, broker.PublishOptions{
			MsgID: event.ID.String(),
			Headers: map[string]string{
				"event_type":     string(event.Type),
				"schema_version": "1",
				"replay":         "true",
			},
		})
		if err != nil {
			failed++
			continue
		}
		if err := s.deps.Store.MarkPublished(r.Context(), event.ID, time.Now().UTC()); err != nil {
			s.deps.Log.Warn("replay published marker failed", "event_id", event.ID.String(), "error", err.Error())
		}
		published++
	}

	s.jsonData(w, http.StatusOK, map[string]any{
		"matched":   len(events),
		"published": published,
		"failed":    failed,
	}, nil)
}
