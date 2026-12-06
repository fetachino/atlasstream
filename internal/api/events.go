package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/auth"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/store"
)

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("request body must contain exactly one JSON object")
	}
	return nil
}

func (s *Server) createEvent(w http.ResponseWriter, r *http.Request) {
	var input domain.CreateEventInput
	if err := decodeJSON(w, r, &input, s.deps.Config.HTTP.MaxBodyBytes); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			s.jsonError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds the configured limit", nil)
			return
		}
		s.jsonError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON: "+err.Error(), nil)
		return
	}

	principal, authenticated := auth.FromContext(r.Context())
	if authenticated {
		// Attribution is derived from the authenticated key, never from JSON.
		input.APIKeyName = principal.KeyName
	}

	now := time.Now().UTC()
	normalized, err := input.Validate(now)
	if err != nil {
		var validation *domain.ValidationError
		if errors.As(err, &validation) {
			s.jsonError(w, r, http.StatusBadRequest, "validation_error", "request validation failed", validation.Details)
			return
		}
		s.deps.Log.Error("event pre-validation failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not validate event", nil)
		return
	}
	if input.ID == "" {
		// Reuse the generated ID so a quota check and the ingest call refer to
		// the same event rather than generating two random UUIDs.
		input.ID = normalized.ID.String()
	}
	if authenticated && principal.DailyEventQuota > 0 {
		_, existingErr := s.deps.Store.GetEvent(r.Context(), normalized.ID)
		if existingErr != nil && !errors.Is(existingErr, domain.ErrNotFound) {
			s.deps.Log.Error("quota duplicate lookup failed", "error", existingErr.Error())
			s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not check event quota", nil)
			return
		}
		if errors.Is(existingErr, domain.ErrNotFound) {
			since := now.Add(-24 * time.Hour)
			used, countErr := s.deps.Store.CountEventsSinceForKey(r.Context(), principal.KeyName, since)
			if countErr != nil {
				s.deps.Log.Error("quota count failed", "error", countErr.Error())
				s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not check event quota", nil)
				return
			}
			if used >= principal.DailyEventQuota {
				w.Header().Set("Retry-After", "3600")
				s.jsonError(w, r, http.StatusTooManyRequests, "quota_exceeded", "daily event quota exceeded for this API key", map[string]any{
					"limit": principal.DailyEventQuota, "used": used, "window": "24h",
				})
				return
			}
		}
	}

	result, err := s.deps.Ingest.Ingest(r.Context(), input, now)
	if err != nil {
		var validation *domain.ValidationError
		var publishErr *ingest.PublishError
		switch {
		case errors.As(err, &validation):
			s.jsonError(w, r, http.StatusBadRequest, "validation_error", "request validation failed", validation.Details)
		case errors.Is(err, domain.ErrIDConflict):
			s.jsonError(w, r, http.StatusConflict, "id_conflict", "an event with this id already exists with different content", nil)
		case errors.As(err, &publishErr):
			s.jsonError(w, r, http.StatusServiceUnavailable, "publish_unavailable", "event was stored but not published; retry the request", map[string]any{
				"event_id":  publishErr.EventID.String(),
				"retryable": true,
			})
		default:
			s.deps.Log.Error("ingest failed", "error", err.Error())
			s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not ingest event", nil)
		}
		return
	}

	status := http.StatusAccepted
	if !result.Created {
		status = http.StatusOK
	}
	// Ingest validates and stores under the request tenant, but the event
	// returned for a fresh insert was built from the input. Include the
	// authenticated tenant in the response rather than leaking an empty field.
	result.Event.TenantID = store.TenantFromContext(r.Context())
	w.Header().Set("Location", "/api/v1/events/"+result.Event.ID.String())
	meta := map[string]any{"created": result.Created, "duplicate": result.Duplicate}
	s.jsonData(w, status, result.Event, meta)
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	filter, err := parseEventFilter(r.URL.Query())
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	items, next, err := s.deps.Store.ListEvents(r.Context(), filter)
	if err != nil {
		if errors.Is(err, store.ErrInvalidCursor) {
			s.jsonError(w, r, http.StatusBadRequest, "invalid_cursor", "cursor is malformed or expired", nil)
			return
		}
		s.deps.Log.Error("list events failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not list events", nil)
		return
	}
	meta := map[string]any{"count": len(items), "limit": filter.Limit}
	if next != "" {
		meta["next_cursor"] = next
	}
	s.jsonData(w, http.StatusOK, items, meta)
}

func parseEventFilter(q url.Values) (store.EventFilter, error) {
	filter := store.EventFilter{}
	if raw := strings.TrimSpace(q.Get("types")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			t, err := domain.ParseEventType(part)
			if err != nil {
				return filter, fmt.Errorf("types: %w", err)
			}
			filter.Types = append(filter.Types, t)
		}
	}
	if raw := strings.TrimSpace(q.Get("status")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			status := domain.Status(strings.TrimSpace(part))
			if !status.Valid() {
				return filter, fmt.Errorf("status: unknown status %q", part)
			}
			filter.Statuses = append(filter.Statuses, status)
		}
	}
	filter.Source = strings.TrimSpace(q.Get("source"))
	if raw := strings.TrimSpace(q.Get("min_severity")); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 5 {
			return filter, errors.New("min_severity must be an integer between 1 and 5")
		}
		filter.MinSeverity = value
	}
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		ts, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return filter, errors.New("since must be an RFC 3339 timestamp")
		}
		filter.Since = &ts
	}
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		ts, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return filter, errors.New("until must be an RFC 3339 timestamp")
		}
		filter.Until = &ts
	}
	if raw := strings.TrimSpace(q.Get("bbox")); raw != "" {
		parts := strings.Split(raw, ",")
		if len(parts) != 4 {
			return filter, errors.New("bbox must be minLon,minLat,maxLon,maxLat")
		}
		values := make([]float64, 4)
		for i, part := range parts {
			value, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
			if err != nil {
				return filter, errors.New("bbox contains a non-numeric value")
			}
			values[i] = value
		}
		box := store.BBox{MinLon: values[0], MinLat: values[1], MaxLon: values[2], MaxLat: values[3]}
		if !box.Valid() {
			return filter, errors.New("bbox is outside WGS84 bounds or has inverted corners")
		}
		filter.BBox = &box
	}
	filter.NeighborhoodID = strings.TrimSpace(q.Get("neighborhood_id"))
	filter.Cursor = strings.TrimSpace(q.Get("cursor"))

	limit, err := queryInt(q, "limit", 50, 1, 200)
	if err != nil {
		return filter, err
	}
	filter.Limit = limit
	return filter, nil
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_id", "event id must be a UUID", nil)
		return
	}
	event, err := s.deps.Store.GetEvent(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			s.jsonError(w, r, http.StatusNotFound, "not_found", "event not found", nil)
			return
		}
		s.deps.Log.Error("get event failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not load event", nil)
		return
	}
	enrichment, err := s.deps.Store.GetEnrichment(r.Context(), id)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		s.deps.Log.Error("get enrichment failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not load enrichment", nil)
		return
	}
	s.jsonData(w, http.StatusOK, eventDetail{Event: event, Enrichment: enrichment}, nil)
}

type eventDetail struct {
	domain.Event
	Enrichment domain.Enrichment `json:"enrichment"`
}

func (s *Server) nearbyEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	lat, err := queryFloat(q, "lat", 0, -90, 90)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", "lat is required and must be between -90 and 90", nil)
		return
	}
	lon, err := queryFloat(q, "lon", 0, -180, 180)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", "lon is required and must be between -180 and 180", nil)
		return
	}
	if _, ok := q["lat"]; !ok {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", "lat is required", nil)
		return
	}
	if _, ok := q["lon"]; !ok {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", "lon is required", nil)
		return
	}
	radius, err := queryFloat(q, "radius_m", 1000, 25, 50000)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	limit, err := queryInt(q, "limit", 50, 1, 200)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	events, err := s.deps.Store.NearbyEvents(r.Context(), domain.Point{Latitude: lat, Longitude: lon}, radius, limit)
	if err != nil {
		s.deps.Log.Error("nearby events failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not query nearby events", nil)
		return
	}
	s.jsonData(w, http.StatusOK, events, map[string]any{"count": len(events), "radius_m": radius})
}

func (s *Server) affectedAreas(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	window, err := queryDuration(q, "window", 24*time.Hour, 30*24*time.Hour)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	minSeverity, err := queryInt(q, "min_severity", 1, 1, 5)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	limit, err := queryInt(q, "limit", 25, 1, 200)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	areas, err := s.deps.Store.AffectedAreas(r.Context(), window, minSeverity, limit)
	if err != nil {
		s.deps.Log.Error("affected areas failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not load affected areas", nil)
		return
	}
	s.jsonData(w, http.StatusOK, areas, map[string]any{
		"count":          len(areas),
		"window_seconds": int64(window.Seconds()),
		"min_severity":   minSeverity,
	})
}

func (s *Server) neighborhoods(w http.ResponseWriter, r *http.Request) {
	items, err := s.deps.Store.ListNeighborhoods(r.Context())
	if err != nil {
		s.deps.Log.Error("list neighborhoods failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not list neighborhoods", nil)
		return
	}
	s.jsonData(w, http.StatusOK, items, map[string]any{"count": len(items)})
}

func (s *Server) metricsSummary(w http.ResponseWriter, r *http.Request) {
	window, err := queryDuration(r.URL.Query(), "window", 24*time.Hour, 30*24*time.Hour)
	if err != nil {
		s.jsonError(w, r, http.StatusBadRequest, "invalid_query", err.Error(), nil)
		return
	}
	summary, err := s.deps.Store.MetricsSummary(r.Context(), window)
	if err != nil {
		s.deps.Log.Error("metrics summary failed", "error", err.Error())
		s.jsonError(w, r, http.StatusInternalServerError, "internal_error", "could not compute metrics summary", nil)
		return
	}
	s.jsonData(w, http.StatusOK, summary, nil)
}

func queryInt(q url.Values, key string, def, min, max int) (int, error) {
	raw := strings.TrimSpace(q.Get(key))
	if raw == "" {
		return def, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", key)
	}
	if value < min || value > max {
		return 0, fmt.Errorf("%s must be between %d and %d", key, min, max)
	}
	return value, nil
}

func queryFloat(q url.Values, key string, def, min, max float64) (float64, error) {
	raw := strings.TrimSpace(q.Get(key))
	if raw == "" {
		return def, nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be numeric", key)
	}
	if value < min || value > max {
		return 0, fmt.Errorf("%s must be between %g and %g", key, min, max)
	}
	return value, nil
}

func queryDuration(q url.Values, key string, def, max time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(q.Get(key))
	if raw == "" {
		return def, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration such as 24h", key)
	}
	if value <= 0 || value > max {
		return 0, fmt.Errorf("%s must be greater than zero and at most %s", key, max)
	}
	return value, nil
}
