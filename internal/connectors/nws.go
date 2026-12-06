// Package connectors turns external feeds into AtlasStream events. Connectors
// are deliberately thin adapters: they normalize data and call the same
// ingestion service as the HTTP API, inheriting validation, idempotency,
// durable persistence, and broker publication.
package connectors

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/store"
)

const nwsSource = "nws"

// TenantStore provisions the tenant a connector writes as.
type TenantStore interface {
	EnsureTenant(ctx context.Context, id, name string) error
}

// Ingester is the shared ingestion path used by API and connectors.
type Ingester interface {
	Ingest(ctx context.Context, input domain.CreateEventInput, now time.Time) (ingest.Result, error)
}

// NWSClient fetches and parses National Weather Service alerts.
type NWSClient struct {
	URL       string
	Area      string
	UserAgent string
	HTTP      *http.Client
	Now       func() time.Time
}

// NewNWSClient builds a client from connector configuration.
func NewNWSClient(cfg config.NWSConnector) *NWSClient {
	return &NWSClient{
		URL:       cfg.URL,
		Area:      cfg.Area,
		UserAgent: "atlasstream/1.0 (geospatial event platform)",
		HTTP:      &http.Client{Timeout: cfg.Timeout},
		Now:       time.Now,
	}
}

type nwsResponse struct {
	Features []nwsFeature `json:"features"`
}

type nwsFeature struct {
	ID         string        `json:"id"`
	Properties nwsProperties `json:"properties"`
	Geometry   *nwsGeometry  `json:"geometry"`
}

type nwsProperties struct {
	ID          string `json:"id"`
	AreaDesc    string `json:"areaDesc"`
	Sent        string `json:"sent"`
	Effective   string `json:"effective"`
	Onset       string `json:"onset"`
	Expires     string `json:"expires"`
	Status      string `json:"status"`
	MessageType string `json:"messageType"`
	Severity    string `json:"severity"`
	Certainty   string `json:"certainty"`
	Urgency     string `json:"urgency"`
	Event       string `json:"event"`
	Headline    string `json:"headline"`
	Description string `json:"description"`
	Instruction string `json:"instruction"`
	SenderName  string `json:"senderName"`
}

type nwsGeometry struct {
	Type        string          `json:"type"`
	Coordinates json.RawMessage `json:"coordinates"`
}

// Fetch retrieves active alerts for the configured area.
func (c *NWSClient) Fetch(ctx context.Context) ([]domain.CreateEventInput, error) {
	u, err := url.Parse(c.URL)
	if err != nil {
		return nil, fmt.Errorf("parse NWS URL: %w", err)
	}
	q := u.Query()
	q.Set("area", c.Area)
	q.Set("status", "actual")
	q.Set("message_type", "alert")
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build NWS request: %w", err)
	}
	req.Header.Set("Accept", "application/geo+json")
	req.Header.Set("User-Agent", c.UserAgent)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch NWS alerts: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("NWS returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, fmt.Errorf("read NWS response: %w", err)
	}
	return ParseNWSAlerts(body, c.Now())
}

// ParseNWSAlerts converts an NWS GeoJSON feature collection into event input.
// Alerts without a usable point or polygon are skipped rather than guessed.
func ParseNWSAlerts(body []byte, now time.Time) ([]domain.CreateEventInput, error) {
	var payload nwsResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode NWS alerts: %w", err)
	}
	out := make([]domain.CreateEventInput, 0, len(payload.Features))
	for _, feature := range payload.Features {
		props := feature.Properties
		if strings.EqualFold(props.Status, "test") || strings.EqualFold(props.MessageType, "test") {
			continue
		}
		lat, lon, ok := geometryCenter(feature.Geometry)
		if !ok {
			continue
		}
		alertID := props.ID
		if alertID == "" {
			alertID = feature.ID
		}
		if alertID == "" {
			continue
		}
		occurred := firstTime(now, props.Effective, props.Onset, props.Sent)
		sentKey := firstNonEmpty(props.Sent, props.Effective, props.Onset)
		description := firstNonEmpty(props.Headline, props.Event, props.Description)
		description = truncateRunes(description, domain.MaxDescriptionLength)
		if utf8.RuneCountInString(description) < 3 {
			continue
		}
		attributes := map[string]json.RawMessage{
			"alert_id":    rawString(alertID),
			"nws_event":   rawString(props.Event),
			"area_desc":   rawString(props.AreaDesc),
			"severity":    rawString(props.Severity),
			"certainty":   rawString(props.Certainty),
			"urgency":     rawString(props.Urgency),
			"sender_name": rawString(props.SenderName),
			"sent":        rawString(props.Sent),
			"expires":     rawString(props.Expires),
			"instruction": rawString(props.Instruction),
		}
		out = append(out, domain.CreateEventInput{
			ID:          nwsEventID(alertID, sentKey).String(),
			Type:        string(domain.TypeSevereWeather),
			Source:      nwsSource,
			Severity:    nwsSeverity(props.Severity),
			Description: description,
			Latitude:    lat,
			Longitude:   lon,
			OccurredAt:  &occurred,
			Attributes:  attributes,
		})
	}
	return out, nil
}

func nwsEventID(alertID, sent string) uuid.UUID {
	key := alertID
	if sent != "" {
		key += "|" + sent
	}
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("atlasstream:nws:"+key))
}

func nwsSeverity(severity string) int {
	switch strings.ToLower(severity) {
	case "extreme":
		return 5
	case "severe":
		return 4
	case "moderate":
		return 3
	case "minor":
		return 2
	default:
		return 2
	}
}

func firstTime(fallback time.Time, values ...string) time.Time {
	for _, value := range values {
		if value == "" {
			continue
		}
		if parsed, err := time.Parse(time.RFC3339, value); err == nil {
			return parsed.UTC()
		}
	}
	return fallback.UTC()
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func truncateRunes(value string, limit int) string {
	if utf8.RuneCountInString(value) <= limit {
		return value
	}
	runes := []rune(value)
	return string(runes[:limit])
}

func rawString(value string) json.RawMessage {
	return json.RawMessage(strconv.Quote(value))
}

func geometryCenter(geometry *nwsGeometry) (float64, float64, bool) {
	if geometry == nil || len(geometry.Coordinates) == 0 || string(geometry.Coordinates) == "null" {
		return 0, 0, false
	}
	var decoded any
	if err := json.Unmarshal(geometry.Coordinates, &decoded); err != nil {
		return 0, 0, false
	}
	var lats, lons []float64
	collectPoints(decoded, &lats, &lons)
	if len(lats) == 0 {
		return 0, 0, false
	}
	var lat, lon float64
	for i := range lats {
		lat += lats[i]
		lon += lons[i]
	}
	lat /= float64(len(lats))
	lon /= float64(len(lons))
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return 0, 0, false
	}
	return lat, lon, true
}

func collectPoints(value any, lats, lons *[]float64) {
	switch typed := value.(type) {
	case []any:
		if len(typed) == 2 {
			first, ok1 := typed[0].(float64)
			second, ok2 := typed[1].(float64)
			if ok1 && ok2 && first >= -180 && first <= 180 && second >= -90 && second <= 90 {
				*lons = append(*lons, first)
				*lats = append(*lats, second)
				return
			}
		}
		for _, item := range typed {
			collectPoints(item, lats, lons)
		}
	}
}

// Runner polls a configured feed and ingests normalized events.
type Runner struct {
	cfg     config.NWSConnector
	client  *NWSClient
	ingest  Ingester
	store   TenantStore
	metrics *observability.Metrics
	log     *slog.Logger
}

// NewRunner builds an NWS connector runner.
func NewRunner(cfg config.NWSConnector, client *NWSClient, ing Ingester, st TenantStore, metrics *observability.Metrics, log *slog.Logger) *Runner {
	return &Runner{cfg: cfg, client: client, ingest: ing, store: st, metrics: metrics, log: log}
}

// Run polls until the context is canceled. Failures are logged and retried on
// the next interval rather than taking down the worker process.
func (r *Runner) Run(ctx context.Context) {
	if !r.cfg.Enabled {
		return
	}
	r.poll(ctx)
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.poll(ctx)
		}
	}
}

func (r *Runner) poll(ctx context.Context) {
	tenantCtx := store.WithTenant(ctx, r.cfg.Tenant)
	if err := r.store.EnsureTenant(tenantCtx, r.cfg.Tenant, "NWS "+r.cfg.Area); err != nil {
		r.log.Warn("nws tenant provisioning failed", "tenant", r.cfg.Tenant, "error", err.Error())
		return
	}
	pollCtx, cancel := context.WithTimeout(tenantCtx, r.cfg.Timeout)
	defer cancel()
	inputs, err := r.client.Fetch(pollCtx)
	if err != nil {
		r.metrics.ConnectorPolls.WithLabelValues(nwsSource, "error").Inc()
		r.log.Warn("nws poll failed", "tenant", r.cfg.Tenant, "error", err.Error())
		return
	}
	created, duplicate, failed := 0, 0, 0
	for _, input := range inputs {
		result, err := r.ingest.Ingest(tenantCtx, input, r.client.Now())
		switch {
		case err != nil:
			failed++
			r.metrics.ConnectorEvents.WithLabelValues(nwsSource, "error").Inc()
			r.log.Warn("nws ingest failed", "alert_id", input.ID, "error", err.Error())
		case result.Created:
			created++
			r.metrics.ConnectorEvents.WithLabelValues(nwsSource, "created").Inc()
		default:
			duplicate++
			r.metrics.ConnectorEvents.WithLabelValues(nwsSource, "duplicate").Inc()
		}
	}
	r.metrics.ConnectorPolls.WithLabelValues(nwsSource, "ok").Inc()
	r.log.Info("nws poll completed", "tenant", r.cfg.Tenant, "alerts", len(inputs), "created", created, "duplicate", duplicate, "failed", failed)
}
