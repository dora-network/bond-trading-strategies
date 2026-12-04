package http

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/dora-network/bond-trading-strategies/authctx"
)

// TenantIDHeader is the request header that carries the DORA tenant
// identifier. When present on an authed request, the value is forwarded
// to DORA on every outbound call. When absent, no tenant-id header is
// attached — DORA decides whether the call requires one. The middleware
// does not 401 on a missing tenant-id; the Authorization header alone is
// enough to authenticate the inbound request.
const TenantIDHeader = "tenant-id"

// KeyProvisioner resolves or creates the DORA API key belonging to the
// authenticated user, for bearer-authenticated requests. The middleware
// substitutes the returned key into the request's auth context so every
// downstream consumer (strategy runs, backtests, the agent principal
// bridge) sees an ApiKey-authenticated request.
type KeyProvisioner interface {
	// StoredKey returns the user's unsealed DORA API key. found is
	// false when no key has been stored.
	StoredKey(ctx context.Context, userID string) (key string, found bool, err error)
	// ProvisionKey creates a DORA API key for the user, seals it, and
	// persists it. Returns the plaintext key.
	ProvisionKey(ctx context.Context, userID string) (string, error)
}

// APIKeyError carries an HTTP status and a user-facing message for
// provisioning failures, so requireAuth can render them verbatim
// instead of guessing a status from the error text.
type APIKeyError struct {
	Status  int
	Message string
}

func (e *APIKeyError) Error() string { return e.Message }

// StatusError reports the HTTP status a DORA endpoint returned on a
// non-2xx response (the message text is unchanged from the plain error
// it wraps). Callers distinguish credential rejection (401/403) from
// transient upstream failures via Status.
type StatusError struct {
	Status int
	Err    error
}

func (e *StatusError) Error() string { return e.Err.Error() }

func (e *StatusError) Unwrap() error { return e.Err }

type doraUserIDContextKey struct{}

// requireAuth is an HTTP middleware that:
//  1. Validates the Authorization header (returns 401 if absent or unrecognised).
//  2. Reads the tenant-id header if present and forwards it on outbound
//     DORA calls via authctx. A missing tenant-id is not an auth failure.
//  3. Calls resolveUserID — which contacts DORA — to confirm the credentials
//     belong to a real user (returns 401 if DORA rejects them).
//  4. Stores the parsed credentials in the request context via authctx
//     so that downstream handlers and the liveDORAClient can read them
//     using the same key, regardless of whether the request was
//     authenticated here or upstream (e.g. the WS router).
//  5. Stores the verified DORA user ID in the request context so that
//     downstream handlers can retrieve it without making additional DORA
//     calls.
//
// Recognised schemes:
//
//	Authorization: ApiKey <key>
//	Authorization: Bearer <token>
//
// Bearer tokens are upgraded to the user's stored or freshly provisioned
// DORA API key before the request proceeds.
func requireAuth(
	resolveUserID func(context.Context) (string, string, error),
	provisioner KeyProvisioner,
	next http.Handler,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" {
			writeError(w, http.StatusUnauthorized, "missing Authorization header")
			return
		}

		// Pre-seed TenantID from the inbound tenant-id header. Precedence
		// is explicit: the header (when set) wins, because explicit
		// per-request tenant claims override the authoritative tenant
		// bound to the user's DORA record. When the header is absent
		// the resolver fills the gap below. Mirrors the original
		// dora-agent auth.Validate path.
		authInfo := authctx.AuthInfo{
			TenantID: strings.TrimSpace(r.Header.Get(TenantIDHeader)),
		}
		switch {
		case strings.HasPrefix(authHeader, "ApiKey "):
			key := strings.TrimPrefix(authHeader, "ApiKey ")
			if key == "" {
				writeError(w, http.StatusUnauthorized, "invalid Authorization header: empty API key")
				return
			}
			authInfo.APIKey = key
		case strings.HasPrefix(authHeader, "Bearer "):
			token := strings.TrimPrefix(authHeader, "Bearer ")
			if token == "" {
				writeError(w, http.StatusUnauthorized, "invalid Authorization header: empty bearer token")
				return
			}
			authInfo.BearerToken = token
		default:
			writeError(w, http.StatusUnauthorized, "invalid Authorization header: unsupported scheme")
			return
		}
		isBearer := authInfo.BearerToken != ""

		ctx := authctx.WithAuthInfo(r.Context(), authInfo)

		userID, tenantID, err := resolveUserID(ctx)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "unauthorised")
			return
		}

		// Fill TenantID from the DORA user record when the client did
		// not claim one. The header (already in authInfo.TenantID
		// above) wins; this only fires when the header was absent.
		if authInfo.TenantID == "" && tenantID != "" {
			authInfo.TenantID = tenantID
			ctx = authctx.WithAuthInfo(ctx, authInfo)
		}

		// Bearer requests are upgraded to the user's DORA API key so
		// downstream consumers (strategy runs, backtests) authenticate
		// with DORA exactly as they do for ApiKey requests. ApiKey
		// requests skip this entirely — no DB reads, no extra DORA
		// calls.
		if isBearer && provisioner != nil {
			key, perr := bearerAPIKey(ctx, resolveUserID, provisioner, userID, authInfo.TenantID)
			if perr != nil {
				status := http.StatusInternalServerError
				var apiErr *APIKeyError
				if errors.As(perr, &apiErr) {
					status = apiErr.Status
				}
				writeError(w, status, perr.Error())
				return
			}
			authInfo.APIKey = key
			authInfo.BearerToken = ""
			ctx = authctx.WithAuthInfo(ctx, authInfo)
		}

		ctx = context.WithValue(ctx, doraUserIDContextKey{}, userID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// bearerAPIKey returns the DORA API key to substitute for a
// bearer-authenticated request: the stored key when one exists and still
// validates against DORA, otherwise a freshly provisioned one. A stored
// key that Dora rejects (e.g. revoked by the user) is transparently
// replaced.
func bearerAPIKey(
	ctx context.Context,
	resolveUserID func(context.Context) (string, string, error),
	provisioner KeyProvisioner,
	userID, tenantID string,
) (string, error) {
	stored, found, err := provisioner.StoredKey(ctx, userID)
	if err != nil {
		var apiErr *APIKeyError
		if errors.As(err, &apiErr) {
			return "", apiErr
		}
		return "", &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not read stored API key: %v", err),
		}
	}
	if found {
		validateCtx := authctx.WithAuthInfo(ctx, authctx.AuthInfo{APIKey: stored, TenantID: tenantID})
		_, _, verr := resolveUserID(validateCtx)
		if verr == nil {
			return stored, nil
		}
		// Re-provision only on explicit credential rejection (key
		// revoked in Dora). Transient upstream failures — 429, 5xx,
		// transport errors — must not replace a possibly-valid stored
		// key, or every DORA hiccup mints a fresh non-expiring key.
		var se *StatusError
		if !errors.As(verr, &se) || (se.Status != http.StatusUnauthorized && se.Status != http.StatusForbidden) {
			return "", &APIKeyError{
				Status:  http.StatusBadGateway,
				Message: fmt.Sprintf("could not validate stored API key: %v", verr),
			}
		}
		// Stored key rejected by Dora — fall through and provision.
	}
	key, err := provisioner.ProvisionKey(ctx, userID)
	if err != nil {
		var apiErr *APIKeyError
		if errors.As(err, &apiErr) {
			return "", apiErr
		}
		return "", &APIKeyError{
			Status:  http.StatusBadGateway,
			Message: fmt.Sprintf("could not provision DORA API key: %v", err),
		}
	}
	return key, nil
}

// doraUserIDFromContext retrieves the DORA user ID stored in ctx by requireAuth.
// The second return value is false when no user ID is present.
func doraUserIDFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(doraUserIDContextKey{}).(string)
	return id, ok && id != ""
}

// RequireAuth is the exported form of requireAuth for sub-routers mounted
// outside this package's own handler (e.g. the dora-agent runtime under
// /v1/agent in cmd/strategy-server). It resolves the caller via the shared
// DORAClient, so it performs exactly the same authentication as the
// strategy routes: Authorization header validation plus a Dora user lookup.
// Pass a non-nil provisioner to upgrade bearer requests to the user's DORA
// API key; nil keeps the existing bearer passthrough.
func RequireAuth(provisioner KeyProvisioner, next http.Handler) http.Handler {
	return requireAuth(func(ctx context.Context) (string, string, error) {
		return NewDORAClient().GetUserID(ctx)
	}, provisioner, next)
}

// RequireAuthWithResolver is the test-friendly form of RequireAuth: it
// accepts a custom Dora user resolver instead of always calling
// NewDORAClient().GetUserID. Production mounts should use RequireAuth;
// tests use this to inject a fake resolver that returns a known user ID
// + tenant ID for a known API key, so the agent's handlers can be
// driven end-to-end without hitting Dora.
func RequireAuthWithResolver(
	resolveUserID func(context.Context) (string, string, error),
	provisioner KeyProvisioner,
	next http.Handler,
) http.Handler {
	return requireAuth(resolveUserID, provisioner, next)
}

// DoraUserIDFromContext retrieves the Dora user ID stored in ctx by
// RequireAuth. Exported so external mounts (the agent's principal bridge
// in cmd/strategy-server) can read the verified identity requireAuth
// resolved.
func DoraUserIDFromContext(ctx context.Context) (string, bool) {
	return doraUserIDFromContext(ctx)
}
