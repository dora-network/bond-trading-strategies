# Bearer Token → API Key Substitution Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
>
> **Repo methodology gate (AGENTS.md overrides the generic commit cadence):** never commit without user review. At the end of each task: stage the task's files, run `pre-commit run`, and if all hooks pass, STOP and prompt the user for review. Do not start the next task until the user says to continue. If pre-commit fails, fix the failure (never skip hooks); if it cannot be fixed, move to the next task and note it.

**Goal:** Bearer-authenticated strategy-server requests are upgraded to the user's DORA API key (looked up or provisioned via `POST /v1/user/apikey` and stored sealed in `agent.users.api_key`), so strategy/backtest creation works with `Authorization: Bearer <token>`.

**Architecture:** The substitution lives in `requireAuth` (`strategy/http/auth.go`) behind a new `KeyProvisioner` interface. A `doraKeyProvisioner` adapter combines the DORA client (`CreateAPIKey`), `users.Store` (sealed-key persistence), and `secrets.Sealer` (AES-256 at rest). ApiKey requests take the existing path byte-for-byte.

**Tech Stack:** Go, pgx/v5, dora-client-go SDK (`CreateAPIKeyForUser`), testify (assert/require), `agenttest.StartPostgres` for DB tests.

**Spec:** `docs/superpowers/specs/2026-12-03-bearer-token-api-key-substitution-design.md`

---

## File structure

| File | Action | Responsibility |
|---|---|---|
| `internal/agent/users/users.go` | modify | Add `EnsureKey` upsert (insert-with-key or update-key-only) |
| `internal/agent/users/users_test.go` | modify | DB tests for `EnsureKey` |
| `strategy/http/auth.go` | modify | `KeyProvisioner` interface, `APIKeyError`, bearer substitution in `requireAuth` |
| `strategy/http/auth_test.go` | modify | Middleware tests with fake provisioner |
| `strategy/http/dora_client.go` | modify | `CreateAPIKey` method on `liveDORAClient` |
| `strategy/http/dora_client_test.go` | modify | httptest test for `CreateAPIKey` |
| `strategy/http/key_provisioner.go` | create | `doraKeyProvisioner` adapter (`StoredKey`/`ProvisionKey`) |
| `strategy/http/key_provisioner_test.go` | create | Adapter unit tests (fakes, no DB) |
| `strategy/http/handler.go` | modify | `keyProvisioner` field + `WithKeyProvisioner` option; pass into `requireAuth` |
| `cmd/strategy-server/main.go` | modify | Build provisioner from `pool` + `encryptionKey`; wire both mounts |

Compile-green ordering: each task leaves the module building and tests passing.

**Deliberate scope cut (vs spec):** the spec's "one end-to-end-style test: bearer → `createRun`" is covered instead by the middleware tests in Task 2 — a nested sink handler is exactly what `createRun` is (it consumes `authctx.AuthInfoFromContext` unchanged). A full `createRun` fixture would add ~100 lines of strategy-config scaffolding for zero additional seam coverage. The `createRun`/backtest code paths are untouched by this change.

---

### Task 1: `users.Store.EnsureKey`

**Files:**
- Modify: `internal/agent/users/users.go`
- Test: `internal/agent/users/users_test.go`

- [ ] **Step 1: Write the failing tests**

Append to `internal/agent/users/users_test.go`:

```go
func TestEnsureKey_InsertsNewUserWithKey(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, _ := users.New(ctx, pool)

	sealed := []byte{0x01, 0x02, 0x03}
	if err := s.EnsureKey(ctx, testUserID, "tenant-A", sealed); err != nil {
		t.Fatalf("EnsureKey: %v", err)
	}

	var gotTenant string
	var gotKey []byte
	if err := pool.QueryRow(ctx,
		`select tenant_id, api_key from agent.users where dora_user_id = $1`, testUserID,
	).Scan(&gotTenant, &gotKey); err != nil {
		t.Fatalf("select: %v", err)
	}
	if gotTenant != "tenant-A" {
		t.Errorf("tenant_id: want tenant-A, got %q", gotTenant)
	}
	if string(gotKey) != string(sealed) {
		t.Errorf("api_key: want %v, got %v", sealed, gotKey)
	}
}

func TestEnsureKey_ConflictUpdatesKeyOnly(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, _ := users.New(ctx, pool)
	if err := s.Ensure(ctx, testUserID, "tenant-A", []string{"TRADER"}); err != nil {
		t.Fatalf("Ensure: %v", err)
	}

	sealed := []byte{0x09}
	if err := s.EnsureKey(ctx, testUserID, "tenant-B", sealed); err != nil {
		t.Fatalf("EnsureKey: %v", err)
	}

	var gotTenant string
	var gotRoles []string
	var gotKey []byte
	if err := pool.QueryRow(ctx,
		`select tenant_id, roles, api_key from agent.users where dora_user_id = $1`, testUserID,
	).Scan(&gotTenant, &gotRoles, &gotKey); err != nil {
		t.Fatalf("select: %v", err)
	}
	if gotTenant != "tenant-A" {
		t.Errorf("tenant_id: want unchanged tenant-A, got %q", gotTenant)
	}
	if len(gotRoles) != 1 || gotRoles[0] != "TRADER" {
		t.Errorf("roles: want unchanged [TRADER], got %v", gotRoles)
	}
	if string(gotKey) != string(sealed) {
		t.Errorf("api_key: want %v, got %v", sealed, gotKey)
	}
}

func TestEnsureKey_RejectsEmptyUserID(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	s, _ := users.New(t.Context(), pool)
	if err := s.EnsureKey(t.Context(), "", "tenant-A", []byte{0x01}); err == nil {
		t.Fatal("want error for empty DoraUserID")
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/agent/users/ -run TestEnsureKey -v`
Expected: FAIL — `s.EnsureKey undefined`

- [ ] **Step 3: Implement `EnsureKey`**

Append to `internal/agent/users/users.go`:

```go
// EnsureKey upserts the user row with the sealed Dora API key. Unlike
// StoreKey (an update, which silently no-ops on a missing row), EnsureKey
// inserts the row when the user has never been mirrored, so a
// bearer-authenticated user can be provisioned with a key on first use.
// On conflict only api_key is updated; the existing tenant_id and roles
// are preserved.
func (s *Store) EnsureKey(ctx context.Context, userID, tenantID string, sealedKey []byte) error {
	if userID == "" {
		return errors.New("users: empty DoraUserID")
	}
	_, err := s.pool.Exec(ctx, `
		insert into agent.users (dora_user_id, tenant_id, api_key)
		values ($1, $2, $3)
		on conflict (dora_user_id) do update set api_key = excluded.api_key`,
		userID, tenantID, sealedKey)
	return err
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/agent/users/ -v`
Expected: PASS (all tests; DB-backed tests require Docker or `AGENT_TEST_PG_DSN` — they self-skip otherwise, matching the existing suite)

- [ ] **Step 5: Commit (after user review gate)**

```bash
git add internal/agent/users/users.go internal/agent/users/users_test.go
pre-commit run
# all hooks pass → prompt user for review → commit on approval:
git commit -m "feat: add users.Store.EnsureKey upsert for key provisioning"
```

---

### Task 2: `KeyProvisioner` seam + bearer substitution in `requireAuth`

**Files:**
- Modify: `strategy/http/auth.go`
- Modify: `strategy/http/handler.go` (field, option, one call site)
- Modify: `cmd/strategy-server/main.go:368` (call-site arity only; nil provisioner until Task 5)
- Test: `strategy/http/auth_test.go`

- [ ] **Step 1: Write the failing middleware tests**

In `strategy/http/auth_test.go`:

(a) Update the helper — add a provisioner parameter and pass it through:

```go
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
```

Update the two existing call sites (`TestRequireAuth_FillsTenantIDFromResolverWhenHeaderAbsent`, `TestRequireAuth_HeaderTenantWinsOverResolver`) to pass `nil` as the third argument.

(b) Add the fake provisioner and the new tests:

```go
// fakeProvisioner records calls and returns canned values.
type fakeProvisioner struct {
	stored       string
	storedOK     bool
	storedErr    error
	storedCalls  int
	provisionKey string
	provisionErr error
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
		return "", "", errors.New("unauthorised")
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
	if got.APIKey != "fresh-key" {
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

- [ ] **Step 3: Implement the seam and substitution in `strategy/http/auth.go`**

Add to imports: `"errors"`, `"fmt"`.

After the `TenantIDHeader` const, add:

```go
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
```

Replace `requireAuth` (lines 39–95) with:

```go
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
		if _, _, verr := resolveUserID(validateCtx); verr == nil {
			return stored, nil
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
```

Update the two exported wrappers (signatures gain the provisioner):

```go
// RequireAuth is the exported form of requireAuth for sub-routers mounted
// outside this package's own handler (e.g. the dora-agent runtime under
// /v1/agent in cmd/strategy-server). It resolves the caller via the shared
// DORAClient, so it performs exactly the same authentication as the
// strategy routes: Authorization header validation plus a Dora user lookup.
// Pass a non-nil provisioner to upgrade bearer requests to the user's
// DORA API key; nil keeps the existing bearer passthrough.
func RequireAuth(provisioner KeyProvisioner, next http.Handler) http.Handler {
	return requireAuth(func(ctx context.Context) (string, string, error) {
		return NewDORAClient().GetUserID(ctx)
	}, provisioner, next)
}
```

and:

```go
func RequireAuthWithResolver(
	resolveUserID func(context.Context) (string, string, error),
	provisioner KeyProvisioner,
	next http.Handler,
) http.Handler {
	return requireAuth(resolveUserID, provisioner, next)
}
```

- [ ] **Step 4: Update the remaining call sites (compile green)**

`strategy/http/handler.go`:
- Add field to the `Handler` struct (near `encryptionKey`): `keyProvisioner KeyProvisioner // nil disables bearer-to-apikey substitution`
- Add option next to `WithEncryptionKey`:

```go
// WithKeyProvisioner enables bearer-to-apikey substitution in the auth
// middleware. nil (the default) keeps bearer requests passing through
// with their token untouched.
func WithKeyProvisioner(p KeyProvisioner) func(*Handler) {
	return func(h *Handler) {
		h.keyProvisioner = p
	}
}
```

- Line 565 becomes: `h.authedMux = requireAuth(h.resolveDORAUserID, h.keyProvisioner, h.mux)`

`cmd/strategy-server/main.go:368` becomes (nil until Task 5 wires the real one):

```go
agentHandler := strategyhttp.RequireAuth(nil, agentPrincipalBridge(agentRuntime))
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `go build ./... && go test ./strategy/http/ -run TestRequireAuth -v`
Expected: build OK; all `TestRequireAuth_*` PASS (including the two pre-existing tenant tests)

- [ ] **Step 6: Commit (after user review gate)**

```bash
git add strategy/http/auth.go strategy/http/auth_test.go strategy/http/handler.go cmd/strategy-server/main.go
pre-commit run
# all hooks pass → prompt user for review → commit on approval:
git commit -m "feat: substitute bearer tokens with stored or provisioned DORA API keys"
```

---

### Task 3: `liveDORAClient.CreateAPIKey`

**Files:**
- Modify: `strategy/http/dora_client.go`
- Test: `strategy/http/dora_client_test.go`

- [ ] **Step 1: Write the failing test**

Append to `strategy/http/dora_client_test.go`:

```go
func TestLiveDORAClientCreateAPIKey(t *testing.T) {
	t.Parallel()

	var gotAuth string
	var gotLabel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1/user/apikey", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		gotAuth = r.Header.Get("Authorization")
		var body struct {
			Label string `json:"label"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotLabel = body.Label
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"key_id": "key-1",
				"api_key": "new-key",
				"label":  "bond-trading-strategies",
			},
		})
	}))
	defer srv.Close()

	cfg := doraclient.NewConfiguration()
	cfg.Servers = doraclient.ServerConfigurations{{URL: srv.URL, Description: "test"}}
	cfg.HTTPClient = srv.Client()
	client := &liveDORAClient{client: doraclient.NewAPIClient(cfg), baseURL: srv.URL, httpClient: srv.Client()}

	key, err := client.CreateAPIKey(authctx.WithAuthInfo(context.Background(), authctx.AuthInfo{BearerToken: "tok-1"}))
	require.NoError(t, err)
	assert.Equal(t, "new-key", key)
	assert.Equal(t, "Bearer tok-1", gotAuth)
	assert.Equal(t, "bond-trading-strategies", gotLabel)
}

func TestLiveDORAClientCreateAPIKeySurfacesUpstreamError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := doraclient.NewConfiguration()
	cfg.Servers = doraclient.ServerConfigurations{{URL: srv.URL, Description: "test"}}
	cfg.HTTPClient = srv.Client()
	client := &liveDORAClient{client: doraclient.NewAPIClient(cfg), baseURL: srv.URL, httpClient: srv.Client()}

	_, err := client.CreateAPIKey(authctx.WithAuthInfo(context.Background(), authctx.AuthInfo{BearerToken: "tok-1"}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "create api key")
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./strategy/http/ -run TestLiveDORAClientCreateAPIKey -v`
Expected: FAIL — `client.CreateAPIKey undefined`

- [ ] **Step 3: Implement `CreateAPIKey`**

In `strategy/http/dora_client.go`, add the label constant to the existing `const` block (line 34–38):

```go
	// apiKeyLabel is stamped onto DORA API keys this service provisions
	// for bearer-authenticated users.
	apiKeyLabel = "bond-trading-strategies"
```

Add the method after `GetUserID` (after line 223):

```go
// CreateAPIKey creates a DORA API key for the authenticated user using
// the request's credentials — the caller must present a bearer token.
// The key is returned in plaintext exactly once by DORA; callers must
// seal and persist it immediately.
func (c *liveDORAClient) CreateAPIKey(ctx context.Context) (string, error) {
	if c == nil || c.client == nil {
		return "", errors.New("DORA client is not configured")
	}

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return "", err
	}

	resp, rawResp, err := c.client.DefaultAPI.
		CreateAPIKeyForUser(authCtx).
		CreateAPIKeyRequest(doraclient.NewCreateAPIKeyRequest(apiKeyLabel)).
		Execute()
	if rawResp != nil && rawResp.Body != nil {
		_ = rawResp.Body.Close()
	}
	if err != nil {
		return "", fmt.Errorf("create api key: %w", err)
	}
	if resp == nil || resp.Data == nil || resp.Data.ApiKey == "" {
		return "", errors.New("create api key: missing api_key in response")
	}
	return resp.Data.ApiKey, nil
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./strategy/http/ -run TestLiveDORAClient -v`
Expected: PASS (new tests + existing `GetUserID`/tenant tests)

- [ ] **Step 5: Commit (after user review gate)**

```bash
git add strategy/http/dora_client.go strategy/http/dora_client_test.go
pre-commit run
# all hooks pass → prompt user for review → commit on approval:
git commit -m "feat: add liveDORAClient.CreateAPIKey via /v1/user/apikey"
```

---

### Task 4: `doraKeyProvisioner` adapter

**Files:**
- Create: `strategy/http/key_provisioner.go`
- Test: `strategy/http/key_provisioner_test.go`

- [ ] **Step 1: Write the failing tests**

Create `strategy/http/key_provisioner_test.go`:

```go
package http

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/dora-network/bond-trading-strategies/internal/agent/secrets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeKeyCreator struct {
	key   string
	err   error
	calls int
}

func (f *fakeKeyCreator) CreateAPIKey(context.Context) (string, error) {
	f.calls++
	return f.key, f.err
}

type fakeKeyStore struct {
	sealed      map[string][]byte
	getErr      error
	ensureErr   error
	ensureCalls int
}

func (f *fakeKeyStore) GetEncryptedKey(_ context.Context, userID string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.sealed[userID], nil
}

func (f *fakeKeyStore) EnsureKey(_ context.Context, _, _ string, _ []byte) error {
	f.ensureCalls++
	return f.ensureErr
}

func testSealer() *secrets.Sealer {
	return secrets.NewSealer(make([]byte, 32))
}

func TestDoraKeyProvisioner_StoredKeyRoundTrip(t *testing.T) {
	t.Parallel()

	sealer := testSealer()
	sealed, err := sealer.Seal([]byte("valid-key"))
	require.NoError(t, err)

	p := NewKeyProvisioner(&fakeKeyCreator{}, &fakeKeyStore{sealed: map[string][]byte{"user-1": sealed}}, sealer)

	key, found, err := p.StoredKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "valid-key", key)
}

func TestDoraKeyProvisioner_StoredKeyNotFound(t *testing.T) {
	t.Parallel()

	p := NewKeyProvisioner(&fakeKeyCreator{}, &fakeKeyStore{sealed: map[string][]byte{}}, testSealer())

	_, found, err := p.StoredKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.False(t, found)
}

func TestDoraKeyProvisioner_StoredKeyUnsealError(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{sealed: map[string][]byte{"user-1": []byte("garbage")}}
	p := NewKeyProvisioner(&fakeKeyCreator{}, store, testSealer())

	_, _, err := p.StoredKey(t.Context(), "user-1")
	require.Error(t, err)
	var apiErr *APIKeyError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, http.StatusInternalServerError, apiErr.Status)
	assert.Contains(t, apiErr.Message, "could not decrypt stored API key")
}

func TestDoraKeyProvisioner_ProvisionKeySealsAndPersists(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{}
	sealer := testSealer()
	p := NewKeyProvisioner(&fakeKeyCreator{key: "fresh-key"}, store, sealer)

	key, err := p.ProvisionKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.Equal(t, "fresh-key", key)
	assert.Equal(t, 1, store.ensureCalls)
}

func TestDoraKeyProvisioner_ProvisionKeyCreateErrorIs502(t *testing.T) {
	t.Parallel()

	p := NewKeyProvisioner(&fakeKeyCreator{err: errors.New("upstream down")}, &fakeKeyStore{}, testSealer())

	_, err := p.ProvisionKey(t.Context(), "user-1")
	require.Error(t, err)
	var apiErr *APIKeyError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, http.StatusBadGateway, apiErr.Status)
	assert.Contains(t, apiErr.Message, "could not provision DORA API key")
}

func TestDoraKeyProvisioner_ProvisionKeyPersistErrorIs500(t *testing.T) {
	t.Parallel()

	p := NewKeyProvisioner(&fakeKeyCreator{key: "fresh-key"}, &fakeKeyStore{ensureErr: errors.New("db write failed")}, testSealer())

	_, err := p.ProvisionKey(t.Context(), "user-1")
	require.Error(t, err)
	var apiErr *APIKeyError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, http.StatusInternalServerError, apiErr.Status)
	assert.Contains(t, apiErr.Message, "could not store API key")
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./strategy/http/ -run TestDoraKeyProvisioner -v`
Expected: FAIL — `NewKeyProvisioner undefined`

- [ ] **Step 3: Implement the adapter**

Create `strategy/http/key_provisioner.go`:

```go
package http

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/dora-network/bond-trading-strategies/authctx"
	"github.com/dora-network/bond-trading-strategies/internal/agent/secrets"
	"github.com/jackc/pgx/v5"
)

// keyCreator is the DORA client capability the provisioner needs;
// satisfied by *liveDORAClient and faked in tests.
type keyCreator interface {
	CreateAPIKey(ctx context.Context) (string, error)
}

// keyStore persists sealed DORA API keys per user; satisfied by
// *users.Store (internal/agent/users) and faked in tests.
type keyStore interface {
	GetEncryptedKey(ctx context.Context, userID string) ([]byte, error)
	EnsureKey(ctx context.Context, userID, tenantID string, sealedKey []byte) error
}

// doraKeyProvisioner implements KeyProvisioner: it resolves the user's
// stored DORA API key from agent.users (sealed at rest with the service
// ENCRYPTION_KEY) or provisions a new one via POST /v1/user/apikey.
type doraKeyProvisioner struct {
	client keyCreator
	store  keyStore
	sealer *secrets.Sealer
}

// NewKeyProvisioner wires a KeyProvisioner from the DORA client, the
// sealed-key store, and the service sealer.
func NewKeyProvisioner(client keyCreator, store keyStore, sealer *secrets.Sealer) KeyProvisioner {
	return &doraKeyProvisioner{client: client, store: store, sealer: sealer}
}

func (p *doraKeyProvisioner) StoredKey(ctx context.Context, userID string) (string, bool, error) {
	sealed, err := p.store.GetEncryptedKey(ctx, userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	if len(sealed) == 0 {
		return "", false, nil
	}
	plain, err := p.sealer.Open(sealed)
	if err != nil {
		return "", false, &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not decrypt stored API key: %v", err),
		}
	}
	return string(plain), true, nil
}

func (p *doraKeyProvisioner) ProvisionKey(ctx context.Context, userID string) (string, error) {
	key, err := p.client.CreateAPIKey(ctx)
	if err != nil {
		return "", &APIKeyError{
			Status:  http.StatusBadGateway,
			Message: fmt.Sprintf("could not provision DORA API key: %v", err),
		}
	}

	sealed, err := p.sealer.Seal([]byte(key))
	if err != nil {
		return "", &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not store API key: %v", err),
		}
	}

	// Tenant precedence was resolved by requireAuth before this call:
	// header value when the client claimed one, else the DORA record.
	tenantID := ""
	if info, ok := authctx.AuthInfoFromContext(ctx); ok {
		tenantID = info.TenantID
	}
	if err := p.store.EnsureKey(ctx, userID, tenantID, sealed); err != nil {
		return "", &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not store API key: %v", err),
		}
	}
	return key, nil
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go build ./... && go test ./strategy/http/ -run TestDoraKeyProvisioner -v`
Expected: build OK; all 6 adapter tests PASS

- [ ] **Step 5: Commit (after user review gate)**

```bash
git add strategy/http/key_provisioner.go strategy/http/key_provisioner_test.go
pre-commit run
# all hooks pass → prompt user for review → commit on approval:
git commit -m "feat: add doraKeyProvisioner for bearer API key lookup and provisioning"
```

---

### Task 5: Production wiring in `cmd/strategy-server/main.go`

**Files:**
- Modify: `cmd/strategy-server/main.go`

- [ ] **Step 1: Add imports**

Add to the dora import block (alphabetical placement):

```go
	agentsecrets "github.com/dora-network/bond-trading-strategies/internal/agent/secrets"
	agentusers "github.com/dora-network/bond-trading-strategies/internal/agent/users"
```

- [ ] **Step 2: Build the provisioner before the handler**

Immediately before `handlerImpl := strategyhttp.NewHandler(` (line ~247), insert:

```go
	// Bearer-to-apikey substitution: provision/lookup the user's DORA
	// API key in the auth middleware so bearer-authenticated requests
	// reach strategy runs and backtests with a usable key. Requires the
	// 32-byte ENCRYPTION_KEY the run store already uses; without it,
	// bearer requests keep passing their token through (previous
	// behaviour) and runs created from them cannot authenticate.
	var keyProvisioner strategyhttp.KeyProvisioner
	if len(encryptionKey) == 32 {
		usersStore, err := agentusers.New(ctx, pool)
		if err != nil {
			slog.Error("open users store for key provisioner", "error", err)
			os.Exit(1)
		}
		keyProvisioner = strategyhttp.NewKeyProvisioner(
			strategyhttp.NewDORAClient(), usersStore, agentsecrets.NewSealer(encryptionKey),
		)
	} else {
		slog.Warn("ENCRYPTION_KEY not configured; bearer requests will not be upgraded to API keys")
	}
```

- [ ] **Step 3: Wire both mounts**

In the `handlerImpl := strategyhttp.NewHandler(...)` option list, after `strategyhttp.WithEncryptionKey(encryptionKey),` add:

```go
		strategyhttp.WithKeyProvisioner(keyProvisioner),
```

At line ~368, replace `strategyhttp.RequireAuth(nil, agentPrincipalBridge(agentRuntime))` with:

```go
	agentHandler := strategyhttp.RequireAuth(keyProvisioner, agentPrincipalBridge(agentRuntime))
```

- [ ] **Step 4: Verify**

Run: `go build ./... && go vet ./cmd/strategy-server/ ./strategy/http/ && go test ./strategy/http/ ./internal/agent/users/ -race`
Expected: build/vet clean; tests PASS

- [ ] **Step 5: Commit (after user review gate)**

```bash
git add cmd/strategy-server/main.go
pre-commit run
# all hooks pass → prompt user for review → commit on approval:
git commit -m "feat: wire bearer-to-apikey provisioner into strategy server"
```

---

## Final verification (after Task 5 approval)

- [ ] `go build ./...`
- [ ] `go test ./strategy/http/ ./internal/agent/users/ -race`
- [ ] `go test ./...` (full suite, per pre-commit's go-test hook)
- [ ] `pre-commit run --all-files`
- [ ] Manual smoke (optional, needs DORA credentials): start strategy-server with `ENCRYPTION_KEY`, send `POST /v1/runs` with `Authorization: Bearer <token>` → 201; second request → 201 without re-provisioning (single DORA create call in server logs); inspect `agent.users.api_key` row sealed.
