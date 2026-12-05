# WS Query-Token Auth Design

## Problem

The browser client (CopyTradingOrdersTable) opens
`wss://strategy-prod.dora.co/v1/notifications/ws?token=<JWT>` and the handshake
fails with a generic `WebSocket connection failed`. Browsers cannot set the
`Authorization` header on a WebSocket handshake, so headerless clients depend on
query-param credentials.

`notificationsRouter` (cmd/strategy-server/main.go) reads credentials from the
`Authorization` header or the `?x-api-key=` query parameter. `?token=` is never
read, so browser clients get `401 "missing or unsupported Authorization header"`
(notifications/handler.go) before the upgrade.

Additionally, these 401s leave **zero trace in CloudWatch**: the WS sub-mux sits
outside the `RequestLog` middleware and the handler's 401 paths use bare
`http.Error` without logging. Today's prod diagnosis had to reproduce the failure
with direct probes because the logs were silent.

## Goal

- Browser clients authenticating with `?token=<JWT>` complete the WS handshake.
- Existing credentials keep working unchanged: `Authorization: ApiKey|Bearer`
  header (the MCP relay's production path) and `?x-api-key=`.
- Failed WS handshakes emit warn-level logs so the failure is visible in
  CloudWatch without request-log coverage.

## Decisions (agreed with user)

- Fix is server-side only; the frontend's existing `?token=` convention becomes
  valid. No frontend change.
- `GetUserID` already validates Bearer JWTs against Dora `/v1/user/self`
  (`liveDORAClient.authHeader` renders `Bearer <token>`), so validation needs
  zero new code.
- No bearer→API-key provisioner substitution on the WS path: a WS session is
  push-only and nothing downstream consumes an API key. REST keeps its
  substitution behavior (2026-12-03 design).
- Include 401 logging in the same change.

## Design

### Credential pickup (cmd/strategy-server/main.go)

`notificationsRouter.ServeHTTP` gains one fallback branch after the existing
`x-api-key` branch. Precedence:

```
Authorization header  >  ?x-api-key=  >  ?token=
```

`?token=<jwt>` maps to `authctx.WithAuthInfo(ctx, authctx.AuthInfo{BearerToken:
tok, TenantID: tenantIDFromRequest(req)})` — same shape as the existing
branches. An empty `token` param is treated as absent, matching `x-api-key`
semantics. The handler stays hermetic; the router owns pickup, as it does today.

### Validation (no changes)

The handler's `ResolveUserID` callback (main.go) calls
`liveDORAClient.GetUserID`, which contacts Dora `/v1/user/self` with the
context's `AuthInfo` — Bearer tokens included. A rejected JWT yields the
existing 401 `unauthorised`.

### 401 logging (notifications/handler.go)

- Missing-credentials path (handler.go ~59): emit
  `h.log.Warn("ws auth failed", "reason", "missing or unsupported credentials")`
  before writing the 401.
- resolveUser failure path (~63-66): emit
  `h.log.Warn("ws auth failed", "err", err, "remote", r.RemoteAddr)` — the err
  is Dora's rejection text, safe to log; no token or key values are ever logged.
- The 401 body text changes from `"missing or unsupported Authorization
  header"` to `"missing or unsupported credentials"` — the old message is
  actively misleading for browser WS clients, which can never send that header.

## Security note (accepted risk)

The JWT rides in the query string: visible in ALB access logs (not enabled
today), browser history, and intermediaries. Same exposure class as the
existing `?x-api-key=` parameter; session JWTs are short-lived. The textbook
mitigation — a one-time WS ticket minted over REST — is deliberately out of
scope (YAGNI, would touch the frontend).

## Testing

- `cmd/strategy-server/notifications_router_test.go`:
  - `?token=` populates `AuthInfo.BearerToken` (and forwards `tenant-id`
    header into `TenantID`).
  - Precedence: header beats `x-api-key` beats `token` when several are present.
  - Empty `?token=` is ignored.
- `notifications/handler_test.go`:
  - Missing-credential 401 and resolveUser-failure 401 each emit a warn log
    (assert on captured slog output) — the regression that matters is silent
    failure.
  - 401 body asserts the new `"missing or unsupported credentials"` text.

## Out of scope

- Frontend changes (none needed).
- Bearer→API-key substitution on the WS path.
- One-time WS ticket scheme.
- Candle-stream read-limit storm (`websocket: message too big`, separate issue
  drowning the prod log group; needs a `SetReadLimit` bump on the ingest
  client).

## Follow-up (2026-12-05): tenant-id query fallback

Post-deploy verification showed a second browser-WS gap: DORA resolves the
Firebase project — and therefore the JWT issuer/audience — **per tenant**
(monorepo `auth.FirebaseProjectIDForTenant`, tenant from the `Tenant-Id`
header or `tenant-id` query parameter). A tenant-scoped token therefore fails
`/v1/user/self` validation with `invalid audience / invalid issuer` when no
tenant accompanies it. Browsers cannot set headers on a WS handshake, so the
`?token=` path alone is not enough for tenants with a Firebase project
override.

`tenantIDFromRequest` now falls back from the `tenant-id` header to the
`tenant-id` query parameter (the same fallback DORA accepts inbound), for all
three credential branches. Header still wins when both are present. Browser
clients connect with `?token=<jwt>&tenant-id=<id>`.
