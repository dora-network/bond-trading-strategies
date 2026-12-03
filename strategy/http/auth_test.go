package http_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dora-network/bond-trading-strategies/authctx"
	strategyhttp "github.com/dora-network/bond-trading-strategies/strategy/http"
)

// requireAuthWithRecording wraps strategyhttp.RequireAuthWithResolver
// with a sink handler that captures the authctx.AuthInfo that landed
// on the request context. Used by the tenant-precedence tests below
// to assert which TenantID value requireAuth ultimately stored.
func requireAuthWithRecording(
	t *testing.T,
	resolveUserID func(context.Context) (string, string, error),
	provisioner strategyhttp.KeyProvisioner,
	rec *authctx.AuthInfo,
) http.Handler {
	t.Helper()
	return strategyhttp.RequireAuthWithResolver(
		resolveUserID,
		provisioner,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if info, ok := authctx.AuthInfoFromContext(r.Context()); ok {
				*rec = *info
			}
			w.WriteHeader(http.StatusOK)
		}),
	)
}

// TestRequireAuth_FillsTenantIDFromResolverWhenHeaderAbsent pins the
// behaviour that bridges the host's auth chain to the agent's
// EnsurePrincipal: when the chatui does not send a tenant-id header,
// requireAuth populates AuthInfo.TenantID from the DORA user record
// (resolved by the resolver via /v1/user/self). Without this, the
// agent's agent.users.tenant_id stays empty and per-tenant queries
// silently degrade.
func TestRequireAuth_FillsTenantIDFromResolverWhenHeaderAbsent(t *testing.T) {
	var got authctx.AuthInfo
	h := requireAuthWithRecording(
		t,
		func(context.Context) (string, string, error) {
			return "user-123", "tenant-dora", nil
		},
		nil,
		&got,
	)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "ApiKey k-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.TenantID != "tenant-dora" {
		t.Errorf("AuthInfo.TenantID: want %q (from resolver), got %q", "tenant-dora", got.TenantID)
	}
	if got.APIKey != "k-1" {
		t.Errorf("AuthInfo.APIKey: want %q, got %q", "k-1", got.APIKey)
	}
}

// TestRequireAuth_HeaderTenantWinsOverResolver pins the precedence
// rule: a client that explicitly claims a tenant via the tenant-id
// header overrides the authoritative tenant bound to the user's DORA
// record. Matches the original dora-agent auth.Validate semantics —
// an explicit claim always wins.
func TestRequireAuth_HeaderTenantWinsOverResolver(t *testing.T) {
	var got authctx.AuthInfo
	h := requireAuthWithRecording(
		t,
		func(context.Context) (string, string, error) {
			return "user-123", "tenant-from-dora", nil
		},
		nil,
		&got,
	)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "ApiKey k-1")
	req.Header.Set(strategyhttp.TenantIDHeader, "tenant-explicit")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.TenantID != "tenant-explicit" {
		t.Errorf("AuthInfo.TenantID: want %q (header), got %q", "tenant-explicit", got.TenantID)
	}
}

// fakeProvisioner records calls and returns canned values.
type fakeProvisioner struct {
	stored         string
	storedOK       bool
	storedErr      error
	storedCalls    int
	provisionKey   string
	provisionErr   error
	provisionCalls int
}

func (f *fakeProvisioner) StoredKey(context.Context, string) (string, bool, error) {
	f.storedCalls++
	if f.storedErr != nil {
		return "", false, f.storedErr
	}
	return f.stored, f.storedOK, nil
}

func (f *fakeProvisioner) ProvisionKey(context.Context, string) (string, error) {
	f.provisionCalls++
	if f.provisionErr != nil {
		return "", f.provisionErr
	}
	return f.provisionKey, nil
}

// credentialAwareResolver validates the credentials requireAuth placed
// on the context: bearer tokens always pass; API keys pass unless
// revoked ("stale-key") — simulating a stored key Dora has since
// rejected.
func credentialAwareResolver(ctx context.Context) (string, string, error) {
	info, _ := authctx.AuthInfoFromContext(ctx)
	if info.APIKey == "stale-key" {
		// Mirror the live client: DORA credential rejection arrives as
		// a StatusError with 401.
		return "", "", &strategyhttp.StatusError{Status: http.StatusUnauthorized, Err: errors.New("unauthorised")}
	}
	return "user-1", "tenant-A", nil
}

func TestRequireAuth_BearerSubstitutesStoredAPIKey(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{stored: "valid-key", storedOK: true}
	var got authctx.AuthInfo
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &got)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.APIKey != "valid-key" || got.BearerToken != "" {
		t.Errorf("AuthInfo: want {APIKey:valid-key BearerToken:\"\"}, got %+v", got)
	}
	if p.provisionCalls != 0 {
		t.Errorf("ProvisionKey calls: want 0, got %d", p.provisionCalls)
	}
}

func TestRequireAuth_BearerProvisionsWhenNoStoredKey(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{provisionKey: "fresh-key"}
	var got authctx.AuthInfo
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &got)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.APIKey != "fresh-key" || got.BearerToken != "" {
		t.Errorf("AuthInfo: want {APIKey:fresh-key BearerToken:\"\"}, got %+v", got)
	}
	if p.provisionCalls != 1 || p.storedCalls != 1 {
		t.Errorf("calls: want stored=1 provision=1, got stored=%d provision=%d", p.storedCalls, p.provisionCalls)
	}
}

func TestRequireAuth_BearerReprovisionsWhenStoredKeyStale(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{stored: "stale-key", storedOK: true, provisionKey: "fresh-key"}
	var got authctx.AuthInfo
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &got)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.APIKey != "fresh-key" || got.BearerToken != "" {
		t.Errorf("AuthInfo.APIKey: want fresh-key after re-provision, got %q", got.APIKey)
	}
	if p.provisionCalls != 1 {
		t.Errorf("ProvisionKey calls: want 1, got %d", p.provisionCalls)
	}
}

func TestRequireAuth_ApiKeyRequestSkipsProvisioner(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{stored: "valid-key", storedOK: true}
	var got authctx.AuthInfo
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &got)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "ApiKey k-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.APIKey != "k-1" {
		t.Errorf("AuthInfo.APIKey: want k-1 untouched, got %q", got.APIKey)
	}
	if p.storedCalls != 0 || p.provisionCalls != 0 {
		t.Errorf("provisioner touched: stored=%d provision=%d, want 0/0", p.storedCalls, p.provisionCalls)
	}
}

func TestRequireAuth_BearerStoredKeyErrorIs500(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{storedErr: errors.New("db down")}
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &authctx.AuthInfo{})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status: want 500, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "could not read stored API key") {
		t.Errorf("body: want stored-key error message, got %q", rec.Body.String())
	}
}

func TestRequireAuth_BearerProvisionErrorIs502(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{provisionErr: errors.New("dora unreachable")}
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &authctx.AuthInfo{})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: want 502, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "could not provision DORA API key") {
		t.Errorf("body: want provision error message, got %q", rec.Body.String())
	}
}

func TestRequireAuth_BearerAPIKeyErrorStatusHonoured(t *testing.T) {
	t.Parallel()
	p := &fakeProvisioner{storedErr: &strategyhttp.APIKeyError{Status: http.StatusForbidden, Message: "key sealed"}}
	h := requireAuthWithRecording(t, credentialAwareResolver, p, &authctx.AuthInfo{})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status: want 403, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "key sealed") {
		t.Errorf("body: want structured message, got %q", rec.Body.String())
	}
}

func TestRequireAuth_BearerWithoutProvisionerPassesThrough(t *testing.T) {
	t.Parallel()
	var got authctx.AuthInfo
	h := requireAuthWithRecording(t, credentialAwareResolver, nil, &got)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: want 200, got %d", rec.Code)
	}
	if got.BearerToken != "tok-1" || got.APIKey != "" {
		t.Errorf("AuthInfo: want bearer passthrough, got %+v", got)
	}
}

// TestRequireAuth_BearerTransientValidationFailureKeepsStoredKey pins
// the Copilot-review fix: a stored key whose DORA validation fails for
// a TRANSIENT reason (429/5xx/transport) must not be replaced — the
// request fails with 502 and the provisioner is never invoked.
func TestRequireAuth_BearerTransientValidationFailureKeepsStoredKey(t *testing.T) {
	t.Parallel()
	// The initial bearer resolve succeeds; only the stored-key
	// validation call (ApiKey credentials) fails with a transient 503.
	resolver := func(ctx context.Context) (string, string, error) {
		if info, _ := authctx.AuthInfoFromContext(ctx); info.APIKey != "" {
			return "", "", &strategyhttp.StatusError{Status: http.StatusServiceUnavailable, Err: errors.New("dora unavailable")}
		}
		return "user-1", "tenant-A", nil
	}
	p := &fakeProvisioner{stored: "valid-key", storedOK: true, provisionKey: "fresh-key"}
	h := requireAuthWithRecording(t, resolver, p, &authctx.AuthInfo{})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: want 502, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "could not validate stored API key") {
		t.Errorf("body: want validation error message, got %q", rec.Body.String())
	}
	if p.provisionCalls != 0 {
		t.Errorf("ProvisionKey calls: want 0 (stored key must survive transient failures), got %d", p.provisionCalls)
	}
}
