package auth

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func testKey(name, tenant string) Key {
	return Key{Name: name, Tenant: tenant, SHA256: Hash("secret-" + name), RateLimit: 10, RateBurst: 10}
}

func TestAPIKeyAuthenticationAndTenant(t *testing.T) {
	a, err := New(ModeAPIKey, []Key{testKey("demo", "seattle")})
	if err != nil {
		t.Fatal(err)
	}
	req := httptestRequest(http.MethodGet, "Bearer secret-demo", "")
	p, ok := a.Authenticate(req)
	if !ok || p.Tenant != "seattle" || p.KeyName != "demo" {
		t.Fatalf("unexpected principal: %+v ok=%v", p, ok)
	}
	ctx := WithPrincipal(context.Background(), p)
	if got := TenantID(ctx); got != "seattle" {
		t.Fatalf("tenant = %q, want seattle", got)
	}
	if got := TenantID(context.Background()); got != "default" {
		t.Fatalf("default tenant = %q", got)
	}
}

func TestTenantsReturnsUniqueSortedTenants(t *testing.T) {
	a, err := New(ModeAPIKey, []Key{
		testKey("one", "zulu"),
		testKey("two", "alpha"),
		testKey("three", "zulu"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := a.Tenants(), []string{"alpha", "zulu"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tenants = %v, want %v", got, want)
	}
	if got := NewNone().Tenants(); len(got) != 0 {
		t.Fatalf("auth-disabled tenants = %v, want none", got)
	}
}

func TestAPIKeyHeaderAndRejection(t *testing.T) {
	a, err := New(ModeAPIKey, []Key{testKey("demo", "seattle")})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := a.Authenticate(httptestRequest(http.MethodGet, "", "secret-demo")); !ok {
		t.Fatal("X-API-Key should authenticate")
	}
	for _, req := range []*http.Request{
		httptestRequest(http.MethodGet, "", ""),
		httptestRequest(http.MethodGet, "Basic abc", ""),
		httptestRequest(http.MethodGet, "Bearer wrong", ""),
	} {
		if _, ok := a.Authenticate(req); ok {
			t.Fatalf("request should not authenticate: %#v", req.Header)
		}
	}
}

func TestPerKeyRateLimiterIsSharedAcrossRequests(t *testing.T) {
	key := testKey("one", "tenant-a")
	key.RateLimit = 0.001
	key.RateBurst = 1
	a, err := New(ModeAPIKey, []Key{key})
	if err != nil {
		t.Fatal(err)
	}
	p1, _ := a.Authenticate(httptestRequest(http.MethodGet, "Bearer secret-one", ""))
	if !p1.Allow() {
		t.Fatal("first request should be allowed")
	}
	p2, _ := a.Authenticate(httptestRequest(http.MethodGet, "Bearer secret-one", ""))
	if p2.Allow() {
		t.Fatal("second request should be rate limited")
	}
}

func TestLoadKeyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	body := `{"keys":[{"name":"ops","tenant":"default","sha256":"` + Hash("token") + `","rate_limit":5,"rate_burst":10}]}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := Load(ModeAPIKey, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := a.Authenticate(httptestRequest(http.MethodGet, "Bearer token", "")); !ok {
		t.Fatal("loaded key should authenticate")
	}
	if _, err := Load(ModeAPIKey, ""); err == nil {
		t.Fatal("missing key file should fail")
	}
}

func TestLoadRejectsTrailingJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	body := `{"keys":[{"name":"ops","tenant":"default","sha256":"` + Hash("token") + `","rate_limit":5,"rate_burst":10}]}{}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(ModeAPIKey, path); err == nil {
		t.Fatal("trailing JSON should fail")
	}
}

func TestNewRejectsInvalidKeys(t *testing.T) {
	tests := []Key{
		{Name: "x", Tenant: "UPPER", SHA256: Hash("x")},
		{Name: "x", Tenant: "ok", SHA256: "nope"},
		{Name: "x", Tenant: "ok", SHA256: Hash("x"), RateLimit: -1},
		{Name: "x", Tenant: "ok", SHA256: Hash("x"), RateLimit: 0, RateBurst: 2},
	}
	for _, key := range tests {
		if _, err := New(ModeAPIKey, []Key{key}); err == nil {
			t.Fatalf("expected invalid key to fail: %+v", key)
		}
	}
	if _, err := New(ModeAPIKey, nil); err == nil {
		t.Fatal("empty key set should fail")
	}
}

func httptestRequest(method, authorization, apiKey string) *http.Request {
	req, _ := http.NewRequest(method, "http://example.test/api/v1/events", nil)
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	return req
}
