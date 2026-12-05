package observability

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/fetachino/atlasstream/internal/config"
)

func TestNewLoggerHonorsFormatAndLevel(t *testing.T) {
	cfg := config.Config{
		Env: config.EnvDevelopment,
		Observability: config.Observability{
			LogLevel:    "warn",
			LogFormat:   "json",
			ServiceName: "atlasstream-test",
		},
	}
	var buf bytes.Buffer
	log := NewLogger(cfg, &buf)
	log.Info("hidden")
	log.Warn("visible", "request_id", "req-1")

	if strings.Contains(buf.String(), "hidden") {
		t.Fatalf("info log was emitted at warn level: %s", buf.String())
	}
	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("expected one JSON log line, got %q: %v", buf.String(), err)
	}
	if entry["level"] != "WARN" || entry["msg"] != "visible" || entry["service"] != "atlasstream-test" {
		t.Fatalf("unexpected log entry: %+v", entry)
	}
}
