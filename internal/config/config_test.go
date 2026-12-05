package config

import (
	"strings"
	"testing"
	"time"
)

func envMap(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	}
}

func TestFromEnvDefaults(t *testing.T) {
	cfg, err := FromEnv(envMap(nil))
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if cfg.HTTP.Addr != ":8080" {
		t.Errorf("addr = %q, want :8080", cfg.HTTP.Addr)
	}
	if cfg.Engine.Workers != 8 {
		t.Errorf("workers = %d, want 8", cfg.Engine.Workers)
	}
	if cfg.FailureLab.Enabled {
		t.Error("failure lab must be disabled by default")
	}
	if cfg.Observability.MetricsEnabled != true {
		t.Error("metrics should be enabled by default")
	}
}

func TestFromEnvOverrides(t *testing.T) {
	cfg, err := FromEnv(envMap(map[string]string{
		"ATLAS_WORKERS":              "16",
		"ATLAS_QUEUE_DEPTH":          "512",
		"ATLAS_PROCESS_TIMEOUT":      "3s",
		"ATLAS_MAX_ATTEMPTS":         "4",
		"ATLAS_RETRY_BASE_DELAY":     "10ms",
		"ATLAS_RETRY_MAX_DELAY":      "1s",
		"ATLAS_MAX_ACK_PENDING":      "64",
		"ATLAS_CORS_ALLOWED_ORIGINS": "http://a.test, http://b.test",
		"ATLAS_FAILURE_LAB_ENABLED":  "true",
		"ATLAS_FAILURE_LAB_TOKEN":    "local-dev-token",
		"ATLAS_WORKER_RESTART_DELAY": "1ms",
		"ATLAS_LOG_LEVEL":            "warn",
		"ATLAS_LOG_FORMAT":           "json",
	}))
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if cfg.Engine.Workers != 16 || cfg.Engine.QueueDepth != 512 {
		t.Fatalf("unexpected engine config: %+v", cfg.Engine)
	}
	if cfg.Engine.ProcessTimeout != 3*time.Second {
		t.Errorf("timeout = %v", cfg.Engine.ProcessTimeout)
	}
	if len(cfg.HTTP.CORSOrigins) != 2 || cfg.HTTP.CORSOrigins[1] != "http://b.test" {
		t.Errorf("origins = %#v", cfg.HTTP.CORSOrigins)
	}
	if !cfg.FailureLab.Enabled {
		t.Error("failure lab should be enabled")
	}
	if cfg.Observability.LogLevel != "warn" || cfg.Observability.LogFormat != "json" {
		t.Errorf("unexpected log config: %+v", cfg.Observability)
	}
}

func TestFromEnvRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
		want  string
	}{
		{"workers zero", "ATLAS_WORKERS", "0", "ATLAS_WORKERS"},
		{"bad duration", "ATLAS_PROCESS_TIMEOUT", "soon", "ATLAS_PROCESS_TIMEOUT"},
		{"bad env", "ATLAS_ENV", "moon", "ATLAS_ENV"},
		{"bad origin", "ATLAS_CORS_ALLOWED_ORIGINS", "not-a-url", "CORS"},
		{"lab without token", "ATLAS_FAILURE_LAB_ENABLED", "true", "FAILURE_LAB_TOKEN"},
		{"bad log level", "ATLAS_LOG_LEVEL", "verbose", "ATLAS_LOG_LEVEL"},
		{"bad log format", "ATLAS_LOG_FORMAT", "xml", "ATLAS_LOG_FORMAT"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := FromEnv(envMap(map[string]string{tc.key: tc.value}))
			if err == nil {
				t.Fatalf("expected an error for %s=%s", tc.key, tc.value)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestFailureLabCannotEnableInProduction(t *testing.T) {
	_, err := FromEnv(envMap(map[string]string{
		"ATLAS_ENV":                 EnvProduction,
		"ATLAS_FAILURE_LAB_ENABLED": "true",
		"ATLAS_FAILURE_LAB_TOKEN":   "some-token",
	}))
	if err == nil || !strings.Contains(err.Error(), "production") {
		t.Fatalf("expected production guard, got %v", err)
	}
}
