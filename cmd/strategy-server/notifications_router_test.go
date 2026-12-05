package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dora-network/bond-trading-strategies/authctx"
	"github.com/dora-network/bond-trading-strategies/cors"
)

// captured records what the test-installed WS handler observed on the
// request context after the notificationsRouter finished populating it.
type captured struct {
	hadAuthInfo bool
	gotAPIKey   string
	gotBearer   string
	gotTenant   string
}

func TestNotificationsRouter_HeaderTakesPrecedence(t *testing.T) {
	cap := &captured{}
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if info, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			cap.hadAuthInfo = true
			cap.gotAPIKey = info.APIKey
			cap.gotTenant = info.TenantID
		}
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?x-api-key=query-key", nil)
	req.Header.Set("Authorization", "ApiKey header-key")
	req.Header.Set("tenant-id", "tenant-A")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, cap.hadAuthInfo)
	assert.Equal(t, "header-key", cap.gotAPIKey)
	assert.Equal(t, "tenant-A", cap.gotTenant)
}

func TestNotificationsRouter_MissingTenantIDStillAttachesCreds(t *testing.T) {
	called := false
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		info, ok := authctx.AuthInfoFromContext(r.Context())
		if !ok || info.APIKey != "header-key" || info.TenantID != "" {
			t.Errorf("expected APIKey set with empty TenantID, got %+v ok=%v", info, ok)
		}
		called = true
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	// Authorization header present, tenant-id absent. The credential
	// is still installed on the context; DORA decides downstream whether
	// the call needs a tenant to succeed.
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws", nil)
	req.Header.Set("Authorization", "ApiKey header-key")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, called)
}

func TestNotificationsRouter_NoCredentialsPassesThrough(t *testing.T) {
	called := false
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			t.Errorf("expected no auth info in context")
		}
		called = true
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, called)
}

func TestNotificationsRouter_TokenQueryPopulatesBearer(t *testing.T) {
	cap := &captured{}
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if info, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			cap.hadAuthInfo = true
			cap.gotBearer = info.BearerToken
			cap.gotAPIKey = info.APIKey
			cap.gotTenant = info.TenantID
		}
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?token=query-jwt", nil)
	req.Header.Set("tenant-id", "tenant-B")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, cap.hadAuthInfo)
	assert.Equal(t, "query-jwt", cap.gotBearer)
	assert.Empty(t, cap.gotAPIKey)
	assert.Equal(t, "tenant-B", cap.gotTenant)
}

func TestNotificationsRouter_APIKeyQueryBeatsTokenQuery(t *testing.T) {
	cap := &captured{}
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if info, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			cap.hadAuthInfo = true
			cap.gotBearer = info.BearerToken
			cap.gotAPIKey = info.APIKey
		}
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?x-api-key=query-key&token=query-jwt", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, cap.hadAuthInfo)
	assert.Equal(t, "query-key", cap.gotAPIKey)
	assert.Empty(t, cap.gotBearer)
}

func TestNotificationsRouter_EmptyTokenIgnored(t *testing.T) {
	called := false
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			t.Errorf("expected no auth info in context")
		}
		called = true
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?token=", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, called)
}

func TestNotificationsRouter_CORSPreflightSucceeds(t *testing.T) {
	// Verify that an OPTIONS preflight against /v1/notifications/ws
	// gets the CORS headers needed for a browser to open a WebSocket
	// from an allowed origin. The router is built with CORS applied
	// to the WS handler, mirroring the production wiring in main.go.
	sub := http.NewServeMux()
	wsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The preflight should never reach the real WS handler.
		t.Errorf("real handler called for OPTIONS: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	})
	corsWrap := cors.New("https://app.example.com")
	sub.Handle("/v1/notifications/ws", corsWrap(wsHandler))
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodOptions, "/v1/notifications/ws", nil)
	req.Header.Set("Origin", "https://app.example.com")
	req.Header.Set("Access-Control-Request-Method", "GET")
	req.Header.Set("Access-Control-Request-Headers", "Authorization, Sec-WebSocket-Protocol")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusNoContent, rr.Code)
	assert.Equal(t, "https://app.example.com", rr.Header().Get("Access-Control-Allow-Origin"))
	assert.Contains(t, rr.Header().Get("Vary"), "Origin")
	assert.Contains(t, rr.Header().Get("Access-Control-Allow-Methods"), "GET")
	assert.Contains(t, rr.Header().Get("Access-Control-Allow-Headers"), "Sec-WebSocket-Protocol")
	assert.Equal(t, "true", rr.Header().Get("Access-Control-Allow-Credentials"))
}

func TestNotificationsRouter_CORSHeadersOnUpgrade(t *testing.T) {
	// Verify that a real GET against /v1/notifications/ws carries
	// the CORS headers on the response (not just the preflight).
	// The handler itself will 401 because we don't wire real auth,
	// but the CORS headers must be present.
	sub := http.NewServeMux()
	wsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	corsWrap := cors.New("https://app.example.com")
	sub.Handle("/v1/notifications/ws", corsWrap(wsHandler))
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?x-api-key=test-key", nil)
	req.Header.Set("Origin", "https://app.example.com")
	req.Header.Set("Authorization", "ApiKey test-key")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
	assert.Equal(t, "https://app.example.com", rr.Header().Get("Access-Control-Allow-Origin"))
	assert.Contains(t, rr.Header().Get("Vary"), "Origin")
	assert.Equal(t, "true", rr.Header().Get("Access-Control-Allow-Credentials"))
}

func TestNotificationsRouter_CORSRejectsDisallowedOrigin(t *testing.T) {
	// A request from an origin not in the allow-list must NOT have
	// Access-Control-Allow-Origin set (the browser will block the
	// response). The server-side handler still runs.
	sub := http.NewServeMux()
	wsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	corsWrap := cors.New("https://app.example.com")
	sub.Handle("/v1/notifications/ws", corsWrap(wsHandler))
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws", nil)
	req.Header.Set("Origin", "https://attacker.example.com")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	assert.Equal(t, http.StatusUnauthorized, rr.Code)
	assert.Empty(t, rr.Header().Get("Access-Control-Allow-Origin"))
}

func TestNotificationsRouter_TenantIDQueryFallback(t *testing.T) {
	cap := &captured{}
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if info, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			cap.hadAuthInfo = true
			cap.gotBearer = info.BearerToken
			cap.gotTenant = info.TenantID
		}
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	// Browsers cannot set the tenant-id header on a WS handshake either;
	// the tenant travels as a query parameter, the same fallback DORA
	// itself accepts (monorepo auth.GetTenantFromQueryOrHeader).
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?token=query-jwt&tenant-id=tenant-Q", nil)
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, cap.hadAuthInfo)
	assert.Equal(t, "query-jwt", cap.gotBearer)
	assert.Equal(t, "tenant-Q", cap.gotTenant)
}

func TestNotificationsRouter_TenantIDHeaderBeatsQuery(t *testing.T) {
	cap := &captured{}
	sub := http.NewServeMux()
	sub.HandleFunc("/v1/notifications/ws", func(w http.ResponseWriter, r *http.Request) {
		if info, ok := authctx.AuthInfoFromContext(r.Context()); ok {
			cap.hadAuthInfo = true
			cap.gotTenant = info.TenantID
		}
		w.WriteHeader(http.StatusOK)
	})
	r := notificationsRouter{fallback: http.NewServeMux(), sub: sub}

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/notifications/ws?token=query-jwt&tenant-id=tenant-Q", nil)
	req.Header.Set("tenant-id", "tenant-H")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.True(t, cap.hadAuthInfo)
	assert.Equal(t, "tenant-H", cap.gotTenant)
}
