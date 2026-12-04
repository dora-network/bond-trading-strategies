# Bearer Token → API Key Substitution Design

**Date:** 2026-12-03
**Status:** Approved design, pending implementation plan
**Scope:** strategy-server authentication middleware

## Problem

Strategy-server accepts `Authorization: Bearer <token>` and validates it via
DORA's `/v1/user/self`, but strategy/backtest creation fails on bearer
requests. The handlers read `authctx.AuthInfo.APIKey` to inject the user's
DORA API key into the strategy (`applyUserAPIKey`) and to encrypt the key
into `strategy_runs.encrypted_api_key`. On a bearer request `APIKey` is
empty, so the created strategy cannot authenticate with DORA and the run
fails.

## Goal

A bearer-authenticated request must behave, downstream, exactly like an
ApiKey-authenticated one:

1. Bearer token authenticates the user via `/v1/user/self` (existing path).
2. If the user already has a DORA API key stored for this service, use it.
3. Otherwise, generate one via DORA, seal and store it, then use it.
4. Substitute the key into the request's auth context; continue with the
   standard workflow.

ApiKey requests (`Authorization: ApiKey <key>`) are unchanged: no database
reads, no extra DORA calls, identical middleware path.

## Decisions (agreed with user)

| Decision | Choice |
|---|---|
| Placement | `requireAuth` middleware (single choke point; all `info.APIKey` consumers covered) |
| Storage | Existing `agent.users.api_key` column (sealed bytea); orchestrator crash-recovery already reads it |
| Failure posture | Fail fast: provisioning failures reject the request with a clear status/message |
| Generated key | Label `bond-trading-strategies`, no expiry |
| Stored-key trust | Validate stored key against DORA once per bearer request; re-provision if revoked |

Rejected alternatives: substitution at handler injection points (4+ call
sites, future consumers silently break); trusting the stored key blindly (a
Dora-side revocation would wedge the stored key permanently).

## Architecture

Two new pieces, one seam; everything else reused.

```
strategy/http (auth.go)          cmd/strategy-server (main.go)
┌─────────────────────┐          ┌──────────────────────────────┐
│ requireAuth         │          │ assembles:                    │
│  + bearer branch:   │◄─────────│  · liveDORAClient (exists)    │
│    KeyProvisioner   │ interface│  · users.Store (exists)       │
└─────────────────────┘          │  · secrets.Sealer (exists)    │
                                 │  · doraKeyProvisioner (NEW)   │
                                 └──────────────────────────────┘
```

### Components

**`KeyProvisioner` interface — new, in `strategy/http`** (consumer-side seam;
the middleware stays free of agent-package imports):

```go
type KeyProvisioner interface {
    // StoredKey returns the user's unsealed DORA API key.
    // found is false when no key has been stored.
    StoredKey(ctx context.Context, userID string) (key string, found bool, err error)
    // ProvisionKey creates a DORA API key for the user, seals it,
    // and persists it. Returns the plaintext key.
    ProvisionKey(ctx context.Context, userID string) (string, error)
}
```

**`doraKeyProvisioner` — new adapter, in `strategy/http`.** Constructor takes
`*liveDORAClient`, `*users.Store`, `*secrets.Sealer`:

- `StoredKey`: `users.Store.GetEncryptedKey(userID)` → nil slice ⇒
  `(, false, nil)`; otherwise `sealer.Open` → `(string(plain), true, nil)`.
- `ProvisionKey`: new `liveDORAClient.CreateAPIKey(ctx)` (below) →
  `sealer.Seal([]byte(key))` → `users.Store.EnsureKey(userID, tenantID, sealed)`
  → return plaintext key. The tenant ID comes from the request's auth context
  (header value wins, else the DORA record — same precedence as `requireAuth`).

**`liveDORAClient.CreateAPIKey(ctx)` — new method, `strategy/http/dora_client.go`.**
Wraps the dora-client-go SDK call `DefaultAPI.CreateAPIKeyForUser(ctx)` with
body `{label: "bond-trading-strategies"}` (no expiry), authenticated with the
request's existing credentials (bearer) via the existing `authContext`
helper. Decodes `data.api_key`. Mirrors the error style of `GetUserID`
(surface status + raw body preview).

**`users.Store.EnsureKey` — new method, `internal/agent/users/users.go`.**

```sql
insert into agent.users (dora_user_id, tenant_id, api_key)
values ($1, $2, $3)
on conflict (dora_user_id) do update set api_key = excluded.api_key
```

Single statement so a bearer user with no `agent.users` row yet is created
with the key (existing `StoreKey` is an `update`, which silently no-ops on a
missing row). `roles` is left empty for brand-new rows; `EnsurePrincipal`
backfills it on the agent subtree. Tenant/roles of existing rows untouched.

**`requireAuth` — modified, `strategy/http/auth.go`.** After the existing
`resolveUserID` succeeds and only when the presented scheme was `Bearer`:

1. `key, found, err := provisioner.StoredKey(ctx, userID)`
   - DB error ⇒ 500 `could not read stored API key: …`
   - unseal error ⇒ 500 `could not decrypt stored API key: …`
2. If found, validate the key once: call `resolveUserID` with a context
   carrying `authctx.AuthInfo{APIKey: key, TenantID: authInfo.TenantID}`.
   Failure (e.g. key revoked in Dora) ⇒ treat as not-found.
3. If not found: `key, err := provisioner.ProvisionKey(ctx, userID)`
   - DORA failure ⇒ 502 `could not provision DORA API key: …`
   - seal/persist failure ⇒ 500 `could not store API key: …`
4. Rewrite the auth info before storing it in the request context:
   `authInfo.APIKey = key; authInfo.BearerToken = ""`.

The raw `Authorization` header is **not** rewritten: nothing downstream
re-parses it (header parsing exists only in `requireAuth` and the WS
router's `authContextFromHeader`, which is out of scope). Tenant
precedence (header wins, else DORA record) is unchanged and evaluated
before substitution.

The middleware's `requireAuth`/`RequireAuth` signatures gain a provisioner
parameter. `RequireAuthWithResolver` (test seam) gains the same parameter;
existing test callers pass `nil`, keeping ApiKey-path behaviour identical.
Bearer requests with a `nil` provisioner keep working through the existing
path but skip substitution — production wiring always supplies one.

## Data flow

Bearer, first time (no stored key):

```
client ── Bearer <token> ──► requireAuth
  1. parse header → authInfo{BearerToken}
  2. resolveUserID(ctx)  → GET /v1/user/self (bearer) → userID, tenantID
  3. StoredKey(userID)   → agent.users.api_key → nil → not found
  4. ProvisionKey(userID):
       POST /v1/user/apikey {label:"bond-trading-strategies"} (bearer)
       ← {key_id, api_key} → seal → users.EnsureKey(userID, tenantID, sealed)
  5. authInfo.APIKey = key; authInfo.BearerToken = "" → ctx
  6. next handler — createRun/backtests read info.APIKey as today
```

Bearer, returning user: steps 1–2, then `StoredKey` finds + unseals, one
validation call (`resolveUserID` with ApiKey credentials) succeeds, step 5
substitutes. Validation failure ⇒ re-provision (step 4), overwriting the
stale row.

ApiKey: steps 1–2 only — byte-for-byte today's behaviour.

## Consumers covered (no handler changes)

- `createRun` / backtest creation — `applyUserAPIKey(strat, apiKey)`
- `strategy_runs.encrypted_api_key` encryption at creation
- order-updates attachment (`info.APIKey` guard at `handler.go:1751`)
- `agentPrincipalBridge` → `StorePrincipalKey` (agent.users mirror)
- live-run crash recovery via orchestrator `KeyProvider` (reads
  `agent.users.api_key` — now populated for bearer-created users too)

## Error handling summary

| Case | Behaviour |
|---|---|
| Bearer token rejected by `/v1/user/self` | 401 `unauthorised` (unchanged) |
| Stored-key lookup DB error | 500 `could not read stored API key: …` |
| Unseal error (e.g. `ENCRYPTION_KEY` rotated) | 500 `could not decrypt stored API key: …` |
| `POST /v1/user/apikey` failure | 502 `could not provision DORA API key: <body>` |
| Seal/persist failure | 500 `could not store API key: …` |
| Stored key revoked in Dora | transparent re-provision, row overwritten |
| Concurrent first-time bearer requests | both may mint keys; both valid; upsert last-write-wins. `ponytail:` no single-flight — add only if Dora rate-limits key creation |

No retries, no cache: bearer traffic is interactive and low-volume. If it
grows, an authcache-style TTL cache around `StoredKey` is the upgrade path
(pattern exists in `internal/agent/authcache.go`).

Security posture: `agent.users.api_key` holds AES-256-GCM ciphertext under
`ENCRYPTION_KEY` (existing `secrets.Sealer`); plaintext exists only in
memory for the request's lifetime.

## Out of scope

- WS notifications router (`authContextFromHeader`) — bearer works there
  today for its own DORA calls; it does not inject keys into strategies.
- MCP server — proxies to strategy-server; substitution happens at the
  strategy-server middleware.
- Key revocation UI/endpoint, key rotation tooling.

## Testing

Unit tests (new, `strategy/http`):

- `requireAuth` + fake `KeyProvisioner`:
  - bearer + stored key → downstream handler sees ApiKey authInfo, correct
    user/tenant in context; provisioner's create path not called
  - bearer + no stored key → provisioned, substituted, stored-key path called once
  - stored key stale (validation 401) → re-provisioned
  - ApiKey request → provisioner never invoked
  - provisioner lookup/create/store errors → 500/502 with message
  - empty bearer / unsupported scheme → unchanged 401s
- `liveDORAClient.CreateAPIKey`: httptest server asserting method, path,
  bearer auth header, `{label}` body, response decoding; mirrors existing
  `GetUserID` tests.
- `users.Store.EnsureKey`: fresh insert; conflict-update overwrites only
  `api_key` (tenant/roles preserved); follows existing store test fixtures.

Integration sanity: existing `handler_test.go` auth tests pass unchanged
(ApiKey path identical). One end-to-end-style test: bearer request →
`createRun` → strategy receives the provisioned key.

Pre-commit verification per repo AGENTS.md: `go test ./strategy/...
./internal/agent/users/... -race`, `golangci-lint run`, then
`pre-commit run` on staged changes; changes shown for user review before
any commit.
