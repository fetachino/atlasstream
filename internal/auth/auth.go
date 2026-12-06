// Package auth implements optional API-key authentication and tenant identity.
package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"

	"golang.org/x/time/rate"
)

// Mode selects how the public API authenticates callers.
type Mode string

const (
	ModeNone   Mode = "none"
	ModeAPIKey Mode = "api_key"
)

const tenantPattern = `^[a-z0-9][a-z0-9_-]{1,63}$`

var tenantRE = regexp.MustCompile(tenantPattern)

// Key is one hashed API key and its tenant policy.
type Key struct {
	Name            string  `json:"name"`
	Tenant          string  `json:"tenant"`
	SHA256          string  `json:"sha256"`
	RateLimit       float64 `json:"rate_limit"`
	RateBurst       int     `json:"rate_burst"`
	DailyEventQuota int64   `json:"daily_event_quota"`
}

type keyFile struct {
	Keys []Key `json:"keys"`
}

// Principal is the authenticated caller attached to a request context.
type Principal struct {
	KeyName         string
	Tenant          string
	DailyEventQuota int64
	limiter         *rate.Limiter
}

// Authenticator validates bearer tokens and exposes per-key rate limiters.
type Authenticator struct {
	mode     Mode
	keys     map[[32]byte]Key
	limiters map[[32]byte]*rate.Limiter
}

// NewNone returns the development authenticator that grants the default tenant.
func NewNone() *Authenticator { return &Authenticator{mode: ModeNone} }

// Load reads a JSON key file. The file is mounted as a secret in production,
// so it is intentionally separate from ordinary environment configuration.
func Load(mode Mode, path string) (*Authenticator, error) {
	if mode == "" {
		mode = ModeNone
	}
	if mode == ModeNone {
		return NewNone(), nil
	}
	if mode != ModeAPIKey {
		return nil, fmt.Errorf("unsupported auth mode %q", mode)
	}
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("auth keys file is required when authentication is enabled")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read auth keys: %w", err)
	}
	var parsed keyFile
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("parse auth keys: %w", err)
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("auth keys file must contain exactly one JSON object")
	}
	return New(mode, parsed.Keys)
}

// New validates keys and builds an authenticator.
func New(mode Mode, keys []Key) (*Authenticator, error) {
	if mode == ModeNone {
		return NewNone(), nil
	}
	if mode != ModeAPIKey {
		return nil, fmt.Errorf("unsupported auth mode %q", mode)
	}
	if len(keys) == 0 {
		return nil, errors.New("at least one API key is required")
	}
	a := &Authenticator{mode: mode, keys: make(map[[32]byte]Key, len(keys)), limiters: make(map[[32]byte]*rate.Limiter, len(keys))}
	names := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		if err := validateKey(key); err != nil {
			return nil, fmt.Errorf("key %d: %w", i+1, err)
		}
		if _, exists := names[key.Name]; exists {
			return nil, fmt.Errorf("duplicate key name %q", key.Name)
		}
		names[key.Name] = struct{}{}
		digest, err := hex.DecodeString(key.SHA256)
		if err != nil {
			return nil, fmt.Errorf("key %q: invalid sha256: %w", key.Name, err)
		}
		var id [32]byte
		copy(id[:], digest)
		if _, exists := a.keys[id]; exists {
			return nil, fmt.Errorf("duplicate API key hash for %q", key.Name)
		}
		a.keys[id] = key
		if key.RateLimit > 0 {
			burst := key.RateBurst
			if burst < 1 {
				burst = 1
			}
			a.limiters[id] = rate.NewLimiter(rate.Limit(key.RateLimit), burst)
		}
	}
	return a, nil
}

func validateKey(key Key) error {
	if strings.TrimSpace(key.Name) == "" {
		return errors.New("name is required")
	}
	if len(key.Name) > 64 {
		return errors.New("name must be at most 64 characters")
	}
	if !tenantRE.MatchString(key.Tenant) {
		return fmt.Errorf("tenant must match %s", tenantPattern)
	}
	if len(key.SHA256) != 64 {
		return errors.New("sha256 must be 64 hexadecimal characters")
	}
	if _, err := hex.DecodeString(key.SHA256); err != nil {
		return errors.New("sha256 must be 64 hexadecimal characters")
	}
	if key.RateLimit < 0 || key.RateBurst < 0 {
		return errors.New("rate limits must not be negative")
	}
	if key.RateBurst > 0 && key.RateLimit == 0 {
		return errors.New("rate_limit must be positive when rate_burst is set")
	}
	if key.DailyEventQuota < 0 {
		return errors.New("daily_event_quota must not be negative")
	}
	return nil
}

// Hash returns the lowercase SHA-256 digest used by key files.
func Hash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Mode reports the configured authentication mode.
func (a *Authenticator) Mode() Mode {
	if a == nil {
		return ModeNone
	}
	return a.mode
}

// Tenants returns the unique tenant IDs referenced by configured keys. The
// API uses this at startup to provision tenant rows before accepting traffic.
func (a *Authenticator) Tenants() []string {
	if a == nil || a.mode != ModeAPIKey {
		return nil
	}
	seen := make(map[string]struct{}, len(a.keys))
	out := make([]string, 0, len(a.keys))
	for _, key := range a.keys {
		if _, ok := seen[key.Tenant]; ok {
			continue
		}
		seen[key.Tenant] = struct{}{}
		out = append(out, key.Tenant)
	}
	sort.Strings(out)
	return out
}

// Authenticate extracts and validates the caller key. It never logs the token.
func (a *Authenticator) Authenticate(r *http.Request) (Principal, bool) {
	if a == nil || a.mode == ModeNone {
		return Principal{KeyName: "anonymous", Tenant: "default"}, true
	}
	token := bearerToken(r)
	if token == "" {
		return Principal{}, false
	}
	sum := sha256.Sum256([]byte(token))
	key, ok := a.keys[sum]
	if !ok {
		return Principal{}, false
	}
	p := Principal{KeyName: key.Name, Tenant: key.Tenant, DailyEventQuota: key.DailyEventQuota}
	p.limiter = a.limiters[sum]
	return p, true
}

func bearerToken(r *http.Request) string {
	if token := strings.TrimSpace(r.Header.Get("X-API-Key")); token != "" {
		return token
	}
	header := strings.TrimSpace(r.Header.Get("Authorization"))
	if header == "" {
		return ""
	}
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return parts[1]
}

// Allow reports whether the principal may issue another request now.
func (p Principal) Allow() bool {
	if p.limiter == nil {
		return true
	}
	return p.limiter.Allow()
}

// Limiter exposes the principal limiter for tests and metrics.
func (p Principal) Limiter() *rate.Limiter { return p.limiter }

// TenantID returns the tenant scope for the current request.
func TenantID(ctx context.Context) string {
	if p, ok := ctx.Value(principalKey{}).(Principal); ok && p.Tenant != "" {
		return p.Tenant
	}
	return "default"
}

// WithPrincipal attaches a principal to a context.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// FromContext returns the request principal, if any.
func FromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

type principalKey struct{}
