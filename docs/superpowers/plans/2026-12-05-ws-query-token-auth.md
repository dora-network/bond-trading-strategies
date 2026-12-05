# WS Query-Token Auth Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make browser WebSocket clients that pass `?token=<JWT>` authenticate against `/v1/notifications/ws`, and make failed WS handshakes visible in CloudWatch.

**Architecture:** One fallback branch in `notificationsRouter` (cmd/strategy-server) maps `?token=` onto `authctx.AuthInfo.BearerToken`; validation is unchanged (`GetUserID` already calls Dora `/v1/user/self` with Bearer creds). The notifications handler gains warn-level logging on its two 401 paths and a reworded 401 body. Spec: `docs/superpowers/specs/2026-12-05-ws-query-token-auth-design.md`.

**Tech Stack:** Go stdlib `net/http`, `log/slog`, `coder/websocket`, `testify`.

**Repo rule (overrides template commit steps):** this repo forbids agent-initiated commits. Every task ends with **stage + pre-commit check**, never `git commit`. Work in the worktree `feat/ws-query-token` (`git branch --show-current` must print `feat/ws-query-token` before any command).

**Import paths:** test files already import the `authctx` and `notifications` packages — copy the exact import block from the file you are editing. Do not retype module paths.

---

### Task 1: Router accepts `?token=` as Bearer

**Files:**
- Modify: `cmd/strategy-server/main.go:484-490` (`notificationsRouter.ServeHTTP` credential pickup)
- Test: `cmd/strategy-server/notifications_router_test.go`

- [ ] **Step 1: Write the failing tests**

In `cmd/strategy-server/notifications_router_test.go`, extend the `captured` struct (line ~18) with one field:

```go
type captured struct {
	hadAuthInfo bool
	gotAPIKey   string
	gotBearer   string
	gotTenant   string
}
```

Add three tests (same package, helpers already imported):

```go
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./cmd/strategy-server/ -run TestNotificationsRouter_TokenQuery -v && go test ./cmd/strategy-server/ -run TestNotificationsRouter_APIKeyQueryBeats -v && go test ./cmd/strategy-server/ -run TestNotificationsRouter_EmptyToken -v`
Expected: first two FAIL (`gotBearer` empty / `gotAPIKey` empty because `token` is never read); `EmptyTokenIgnored` may already PASS (it pins the fallback ordering against regressions).

- [ ] **Step 3: Implement the branch**

In `cmd/strategy-server/main.go`, in `notificationsRouter.ServeHTTP`, extend the credential pickup (currently `if newCtx, ok := authContextFromHeader(...); ok { ... } else if key := req.URL.Query().Get("x-api-key"); key != "" { ... }`) with one more `else if`:

```go
	} else if key := req.URL.Query().Get("x-api-key"); key != "" {
		ctx = authctx.WithAuthInfo(ctx, authctx.AuthInfo{APIKey: key, TenantID: tenantIDFromRequest(req)})
	} else if tok := req.URL.Query().Get("token"); tok != "" {
		// Browsers cannot set the Authorization header on a WebSocket
		// handshake, so the session JWT travels as ?token=. GetUserID
		// validates it against DORA /v1/user/self directly.
		ctx = authctx.WithAuthInfo(ctx, authctx.AuthInfo{BearerToken: tok, TenantID: tenantIDFromRequest(req)})
	}
```

Also update the comment block above the pickup (lines ~476-483) to document the new precedence: `Authorization header > ?x-api-key= > ?token=`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./cmd/strategy-server/ -run TestNotificationsRouter -v`
Expected: all PASS, including the pre-existing precedence/CORS tests.

- [ ] **Step 5: Stage and pre-commit**

```bash
git add cmd/strategy-server/main.go cmd/strategy-server/notifications_router_test.go
pre-commit run --files cmd/strategy-server/main.go cmd/strategy-server/notifications_router_test.go
```

Expected: hooks pass. Do NOT commit — user reviews.

### Task 2: Handler logs 401s, reworded message

**Files:**
- Modify: `notifications/handler.go:56-67` (the two 401 paths in `ServeHTTP`)
- Test: `notifications/handler_test.go`

- [ ] **Step 0: Check for assertions on the old body text**

Run: `grep -rn "missing or unsupported Authorization" --include="*.go" .`
Expected: only `notifications/handler.go:59`. If any test asserts the old string, update it to the new one in Step 3.

- [ ] **Step 1: Write the failing tests**

Append to `notifications/handler_test.go` (package `notifications_test`; `captureLog` is already available in the package's test files). New stdlib imports: `bytes`, `errors`, `io`, `log/slog` (`net/http` is already imported).

```go
func TestHandler_WarnLogAndBodyOnMissingCredentials(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(bus, func(_ context.Context) (string, error) {
		return "user-1", nil
	}, notifications.WithHandlerLogger(log))
	srv := httptest.NewServer(h)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/v1/notifications/ws")
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(body), "missing or unsupported credentials")
	assert.Contains(t, buf.String(), "ws auth failed")
}

func TestHandler_WarnLogOnResolveUserFailure(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(bus, func(_ context.Context) (string, error) {
		return "", errors.New("dora rejected credential")
	}, notifications.WithHandlerLogger(log))
	srv := httptest.NewServer(h)
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/notifications/ws", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer some-jwt")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	assert.Contains(t, buf.String(), "ws auth failed")
	assert.Contains(t, buf.String(), "dora rejected credential")
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./notifications/ -run TestHandler_WarnLog -v`
Expected: FAIL — no `ws auth failed` line in the captured log, and the body still says `missing or unsupported Authorization header`.

- [ ] **Step 3: Implement logging + reworded message**

In `notifications/handler.go` `ServeHTTP`, replace the two 401 paths:

```go
	if _, ok := authctx.AuthInfoFromContext(r.Context()); !ok {
		authHeader := r.Header.Get("Authorization")
		if !strings.HasPrefix(authHeader, "ApiKey ") && !strings.HasPrefix(authHeader, "Bearer ") {
			h.log.Warn("ws auth failed", "reason", "missing or unsupported credentials")
			http.Error(w, "missing or unsupported credentials", http.StatusUnauthorized)
			return
		}
	}
	userID, err := h.resolveUser(r.Context())
	if err != nil {
		h.log.Warn("ws auth failed", "err", err, "remote", r.RemoteAddr)
		http.Error(w, "unauthorised", http.StatusUnauthorized)
		return
	}
```

Never log token or key values — only the error text and remote address.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./notifications/ -v`
Expected: all PASS, including the pre-existing `TestHandler_RejectsMissingAuth`.

- [ ] **Step 5: Stage and pre-commit**

```bash
git add notifications/handler.go notifications/handler_test.go
pre-commit run --files notifications/handler.go notifications/handler_test.go
```

Expected: hooks pass. Do NOT commit — user reviews.

### Task 3: Full verification

- [ ] **Step 1: Package tests**

Run: `go test ./cmd/strategy-server/ ./notifications/`
Expected: PASS (mcp tests unaffected; no signature changes anywhere).

- [ ] **Step 2: Lint the touched scope**

Run: `golangci-lint run ./cmd/strategy-server/... ./notifications/...`
Expected: no new findings.

- [ ] **Step 3: Confirm staged set and stop for user review**

```bash
git status --short   # expect: staged spec doc + the 4 files from Tasks 1-2, nothing unstaged
git diff --cached --stat
```

Prompt the user to review `git diff --cached` and commit. After merge+deploy, verify in prod with a browser-UA probe: `GET /v1/notifications/ws?token=<valid JWT>` must return 101 (or at minimum no longer `missing or unsupported Authorization header`), and CloudWatch must show `ws auth failed` warn lines for bad creds.
