package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	flag "github.com/spf13/pflag"

	"github.com/dora-network/bond-trading-strategies/authctx"
	"github.com/dora-network/bond-trading-strategies/candles"
	"github.com/dora-network/bond-trading-strategies/cors"
	agentconfig "github.com/dora-network/bond-trading-strategies/internal/agent/config"
	agenthttpapi "github.com/dora-network/bond-trading-strategies/internal/agent/httpapi"
	agentsecrets "github.com/dora-network/bond-trading-strategies/internal/agent/secrets"
	agentusers "github.com/dora-network/bond-trading-strategies/internal/agent/users"
	agentwiring "github.com/dora-network/bond-trading-strategies/internal/agent/wiring"
	"github.com/dora-network/bond-trading-strategies/notifications"
	"github.com/dora-network/bond-trading-strategies/notifications/orderupdates"
	"github.com/dora-network/bond-trading-strategies/prices"
	"github.com/dora-network/bond-trading-strategies/ratelimit"
	strategycore "github.com/dora-network/bond-trading-strategies/strategy"
	"github.com/dora-network/bond-trading-strategies/strategy/breakout"
	"github.com/dora-network/bond-trading-strategies/strategy/copytrading"
	strategyhttp "github.com/dora-network/bond-trading-strategies/strategy/http"
	"github.com/dora-network/bond-trading-strategies/strategy/meanreversion"
	"github.com/dora-network/bond-trading-strategies/strategy/momentum"
	"github.com/dora-network/bond-trading-strategies/strategy/twap"
	"github.com/dora-network/bond-trading-strategies/strategy/vwap"
	"github.com/dora-network/bond-trading-strategies/streams"
	"github.com/dora-network/bond-trading-strategies/trades"
)

// newCandleRegistry wires the live candle feed for candle-driven
// strategies. The registry is a read-only consumer: it never persists
// candles and must NOT carry a candles store, because a shared
// candles_history table would hand the stream a resume cursor at ~now
// (price-daemon writes continuously), silently defeating the
// Config.Since warm start. A nil store becomes a no-op so Config.Since
// governs bootstrap depth.
func newCandleRegistry(wsBaseURL, apiKey string) *strategycore.CandleRegistry {
	return strategycore.NewCandleRegistry(strategycore.CandleRegistryConfig{
		WSBaseURL: wsBaseURL,
		APIKey:    apiKey,
	})
}

// newTradeHistoryStore wires a Postgres-backed trades.TradeStore for
// the breakout / mean-reversion / VWAP backtest trade sources. Returns
// nil when pool is nil so a missing DATABASE_URL leaves those features
// disabled rather than crashing startup.
func newTradeHistoryStore(pool *pgxpool.Pool) trades.TradeStore {
	if pool == nil {
		return nil
	}
	return trades.NewPGStore(pool)
}

// newMRCandleStore wires the candle-history store for mean-reversion
// backtests. nil when pool is nil (no DATABASE_URL).
func newMRCandleStore(pool *pgxpool.Pool) *candles.PGStore {
	if pool == nil {
		return nil
	}
	return candles.NewPGStore(pool)
}

//nolint:funlen, mnd // main function with flag setup and orchestration
func main() {
	addr := flag.StringP("addr", "a", envOr("ADDR", ":8081"), "HTTP address to listen on")
	dbURL := flag.StringP("db-url", "d", envOr("DATABASE_URL", ""), "Postgres connection string (required)")
	wsURL := flag.StringP("ws-url", "s", envOr("WS_URL", "wss://dev.dora.co"), "WebSocket base URL")
	apiKey := flag.StringP("api-key", "k", envOr("WS_API_KEY", envOr("API_KEY", "")), "API key for the DORA WebSocket price feed")
	doraBaseURL := flag.StringP("dora-base-url", "b", envOr("DORA_BASE_URL", ""), "DORA HTTP base URL")
	fredAPIKey := flag.StringP("fred-api-key", "f", envOr("FRED_API_KEY", ""), "FRED API key")
	encryptionKeyHex := flag.StringP("encryption-key", "e", envOr("ENCRYPTION_KEY", ""),
		"32-byte AES-256 key (hex) for encrypting user API keys at rest")
	reconnectDelay := flag.DurationP("reconnect-delay", "r", 5*time.Second, "Delay between reconnect attempts") //nolint:mnd
	logLevel := flag.StringP("log-level", "l", "", "Log level (DEBUG, INFO, WARN, ERROR); overrides LOG_LEVEL env")
	corsAllowedOrigins := flag.String("cors-allowed-origins",
		envOr("CORS_ALLOWED_ORIGINS", ""),
		"Comma-separated list of allowed CORS origins; * allows all")

	// Rate-limiting flags
	rateLimitEnabled := flag.Bool("rate-limit", envOrBool("RATE_LIMIT", true), "Enable rate limiting")
	rateLimitReadRPS := flag.Float64("rate-limit-read-rps", envOrFloat("RATE_LIMIT_READ_RPS", 20), "Per-user read requests per second")
	rateLimitReadBurst := flag.Int("rate-limit-read-burst", envOrInt("RATE_LIMIT_READ_BURST", 40), "Per-user read burst capacity")
	rateLimitWriteRPS := flag.Float64("rate-limit-write-rps", envOrFloat("RATE_LIMIT_WRITE_RPS", 2), "Per-user write requests per second")
	rateLimitWriteBurst := flag.Int("rate-limit-write-burst", envOrInt("RATE_LIMIT_WRITE_BURST", 5), "Per-user write burst capacity")
	rateLimitGlobalRPS := flag.Float64("rate-limit-global-rps", envOrFloat("RATE_LIMIT_GLOBAL_RPS", 100), "Global requests per second")
	rateLimitGlobalBurst := flag.Int("rate-limit-global-burst", envOrInt("RATE_LIMIT_GLOBAL_BURST", 200), "Global burst capacity")
	rateLimitIPRPS := flag.Float64("rate-limit-ip-rps", envOrFloat("RATE_LIMIT_IP_RPS", 30), "Per-IP requests per second")
	rateLimitIPBurst := flag.Int("rate-limit-ip-burst", envOrInt("RATE_LIMIT_IP_BURST", 60), "Per-IP burst capacity")
	rateLimitTrustProxy := flag.Bool("rate-limit-trust-proxy",
		envOrBool("RATE_LIMIT_TRUST_PROXY", false),
		"Trust X-Forwarded-For for IP extraction")

	notificationsEnabled := flag.Bool("notifications-enabled", envOrBool("NOTIFICATIONS_ENABLED", true),
		"Enable the /v1/notifications/ws WebSocket endpoint")
	flag.Parse()

	setLogLevel(*logLevel)
	*fredAPIKey = optionalEnvValue(*fredAPIKey)
	if *fredAPIKey == "" {
		if err := os.Unsetenv("FRED_API_KEY"); err != nil {
			slog.Error("failed to unset FRED_API_KEY", "err", err)
			os.Exit(1)
		}
	}
	if *dbURL == "" {
		fmt.Fprintln(os.Stderr, "error: -db-url (or DATABASE_URL) is required")
		flag.Usage()
		os.Exit(1)
	}

	var encryptionKey []byte
	if *encryptionKeyHex != "" {
		var err2 error
		encryptionKey, err2 = hex.DecodeString(*encryptionKeyHex)
		if err2 != nil {
			fmt.Fprintln(os.Stderr, "error: --encryption-key must be a valid hex string")
			os.Exit(1)
		}
		if len(encryptionKey) != 32 {
			fmt.Fprintln(os.Stderr, "error: --encryption-key must decode to exactly 32 bytes (64 hex chars)")
			os.Exit(1)
		}
	}
	if *doraBaseURL != "" {
		if err := os.Setenv("DORA_BASE_URL", *doraBaseURL); err != nil {
			slog.Error("failed to set DORA_BASE_URL", "err", err)
			os.Exit(1)
		}
	}
	if *fredAPIKey != "" {
		if err := os.Setenv("FRED_API_KEY", *fredAPIKey); err != nil {
			slog.Error("failed to set FRED_API_KEY", "err", err)
			os.Exit(1)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		slog.Error("failed to connect to Postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	pricesHandler := prices.New(prices.Config{
		BaseURL: *wsURL,
		DBURL:   *dbURL,
		APIKey:  *apiKey,
	})
	pricesDaemon := streams.New(streams.Config{ReconnectDelay: *reconnectDelay})
	errCh := make(chan error, 2) //nolint:mnd
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := pricesDaemon.Run(ctx, pricesHandler.Stream); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- err
		}
	})

	// Start the live trade stream for copy-trading runs.
	tradeStream := streams.NewTradeStream()
	if *apiKey != "" {
		doraClient := strategyhttp.NewDORAClient()
		obCtx := authctx.WithAPIKey(ctx, *apiKey)
		orderbooks, err := doraClient.ListOrderBooks(obCtx)
		if err != nil {
			slog.Error("failed to list order books for trade stream", "err", err)
		} else {
			openBooks := make([]uuid.UUID, 0, len(orderbooks))
			for _, ob := range orderbooks {
				if ob.Status == "OPEN" {
					openBooks = append(openBooks, uuid.MustParse(ob.ID))
				}
			}
			wg.Go(func() {
				if err := tradeStream.Start(ctx, *wsURL, *apiKey, openBooks); err != nil && !errors.Is(err, context.Canceled) {
					errCh <- err
				}
			})
		}
	}

	log := slog.With("service", "strategy-server")
	service := strategycore.NewService(strategycore.WithBaseContext(ctx))

	var notifier notifications.Notifier
	if *notificationsEnabled {
		bus := notifications.NewBus(
			notifications.NewPGLog(pool),
			notifications.NewHub(),
			notifications.WithLogger(func(format string, args ...any) { log.Info(format, args...) }),
		)
		notifier = bus

		wg.Go(func() {
			retentionLoop(ctx, bus, log)
		})
	}
	runStore := strategyhttp.NewPGRunStore(pool)

	var orderUpdatesManager orderupdates.Manager
	if notifier != nil {
		lookup := func(ctx context.Context, id uuid.UUID) (string, string, bool) {
			detail, err := runStore.LookupRunByID(ctx, id)
			if err != nil || detail == nil {
				return "", "", false
			}
			return detail.DORAUserID, detail.Status, true
		}
		orderUpdatesManager = orderupdates.NewManager(
			ctx,
			notifier,
			lookup,
			[]string{
				meanreversion.StrategyType,
				copytrading.StrategyType,
				breakout.StrategyType,
				momentum.StrategyType,
				twap.StrategyType,
				vwap.StrategyType,
			},
			orderupdates.NewStream(*wsURL, log),
			orderupdates.WithLogger(log),
		)
		defer orderUpdatesManager.Close()
	}

	decisionStore := strategyhttp.NewPGDecisionStore(pool)

	candleReg := newCandleRegistry(*wsURL, *apiKey)

	// Bearer-to-apikey substitution: provision/lookup the user's DORA
	// API key in the auth middleware so bearer-authenticated requests
	// reach strategy runs and backtests with a usable key. ENCRYPTION_KEY
	// is mandatory for this server — the agent wiring below already
	// refuses to start without a 32-byte key (it seals provider
	// credentials and enables crash recovery) — so the same requirement
	// applies here and is enforced up front with a clear message.
	if len(encryptionKey) != 32 {
		slog.Error("ENCRYPTION_KEY must be set to a 32-byte hex key (64 hex chars); " +
			"bearer requests cannot be upgraded to API keys without it")
		os.Exit(1)
	}
	usersStore, err := agentusers.New(ctx, pool)
	if err != nil {
		slog.Error("open users store for key provisioner", "error", err)
		os.Exit(1)
	}
	keyProvisioner := strategyhttp.NewKeyProvisioner(
		strategyhttp.NewDORAClient(), usersStore, agentsecrets.NewSealer(encryptionKey),
	)

	handlerImpl := strategyhttp.NewHandler(
		service,
		strategyhttp.WithRunStore(runStore),
		strategyhttp.WithBacktestStore(strategyhttp.NewPGBacktestStore(pool)),
		// runStore also serves as the per-run StateStore for execution
		// strategies (TWAP) — it implements strategy.StateStore.
		strategyhttp.WithStateStore(runStore),
		strategyhttp.WithDecisionStore(decisionStore),
		strategyhttp.WithDecisionReader(decisionStore),
		strategyhttp.WithTradesHistoryStore(copytrading.NewPGTradesHistoryStore(pool)),
		strategyhttp.WithPricesHandler(pricesHandler),
		strategyhttp.WithTradeStream(tradeStream),
		strategyhttp.WithCandleFeed(candleReg),
		// Breakout backtests read the same candles_history surface.
		strategyhttp.WithBreakoutCandleStore(newMRCandleStore(pool)),
		strategyhttp.WithTradeHistoryStore(newTradeHistoryStore(pool)),
		// Wire the mean-reversion backtest candle source; nil (no
		// DATABASE_URL) leaves the strategy to self-wire/fail per request.
		strategyhttp.WithMeanReversionCandleStore(newMRCandleStore(pool)),
		// Momentum backtests read the same candles_history surface.
		strategyhttp.WithMomentumCandleStore(newMRCandleStore(pool)),
		strategyhttp.WithLogger(log),
		strategyhttp.WithEncryptionKey(encryptionKey),
		strategyhttp.WithKeyProvisioner(keyProvisioner),
		strategyhttp.WithNotifier(notifier),
		strategyhttp.WithOrderUpdatesManager(orderUpdatesManager),
	)
	restorer, ok := handlerImpl.(interface{ RestoreRuns(context.Context) error })
	if !ok {
		slog.Error("strategy handler does not support run restore")
		os.Exit(1)
	}
	if err := restorer.RestoreRuns(ctx); err != nil {
		slog.Error("failed to restore strategy runs", "err", err)
		os.Exit(1)
	}

	backtestRestorer, ok := handlerImpl.(interface{ RestoreBacktests(context.Context) error })
	if !ok {
		slog.Error("strategy handler does not support backtest restore")
		os.Exit(1)
	}
	if err := backtestRestorer.RestoreBacktests(ctx); err != nil {
		slog.Error("failed to restore strategy backtests", "err", err)
		os.Exit(1)
	}

	// dora-agent runtime: constructed from the same pool + ENCRYPTION_KEY
	// the strategy handler uses, mounted at /v1/agent behind requireAuth.
	agentCfg, err := agentconfig.Load()
	if err != nil {
		slog.Error("agent config load failed", "err", err)
		os.Exit(1)
	}
	agentRuntime, err := agentwiring.Wire(ctx, pool, encryptionKey, agentCfg, log)
	if err != nil {
		slog.Error("agent wiring failed", "err", err)
		os.Exit(1)
	}
	defer func() { _ = agentRuntime.Close(context.Background()) }()

	rlCfg := ratelimit.Config{
		Enabled:    *rateLimitEnabled,
		TrustProxy: *rateLimitTrustProxy,
		Read:       ratelimit.TierConfig{RPS: *rateLimitReadRPS, Burst: *rateLimitReadBurst},
		Write:      ratelimit.TierConfig{RPS: *rateLimitWriteRPS, Burst: *rateLimitWriteBurst},
		Global:     ratelimit.TierConfig{RPS: *rateLimitGlobalRPS, Burst: *rateLimitGlobalBurst},
		IP:         ratelimit.TierConfig{RPS: *rateLimitIPRPS, Burst: *rateLimitIPBurst},
	}
	rl := ratelimit.NewLimiter(rlCfg, log)
	defer rl.Stop()
	wrappedHandler := rl.Middleware(handlerImpl)

	if *corsAllowedOrigins != "" {
		wrappedHandler = cors.New(*corsAllowedOrigins)(wrappedHandler)
	}

	exemptLogPaths := map[string]struct{}{
		"/healthz":    {},
		"/v1/openapi": {},
	}
	wrappedHandler = strategyhttp.RequestLog(log, exemptLogPaths)(wrappedHandler)

	if notifier != nil {
		wsSubMux := http.NewServeMux()
		wsPatterns, wsAllowAll := cors.OriginPatterns(*corsAllowedOrigins)
		var wsHandler http.Handler = notifications.NewHandler(
			notifier,
			func(ctx context.Context) (string, error) {
				if _, ok := authctx.AuthInfoFromContext(ctx); !ok {
					return "", errors.New("missing auth info in context")
				}
				client := strategyhttp.NewDORAClient()
				id, _, err := client.GetUserID(ctx)
				return id, err
			},
			notifications.WithHandlerLogger(log),
			notifications.WithAcceptOptions(websocket.AcceptOptions{
				OriginPatterns:     wsPatterns,
				InsecureSkipVerify: wsAllowAll,
			}),
		)
		if *corsAllowedOrigins != "" {
			wsHandler = cors.New(*corsAllowedOrigins)(wsHandler)
		}
		wsSubMux.Handle("/v1/notifications/ws", wsHandler)
		wrappedHandler = notificationsRouter{fallback: wrappedHandler, sub: wsSubMux}
	}

	// Agent mount: /v1/agent/* routes through the host's requireAuth and a
	// bridge that forwards the resolved Dora identity into the agent
	// httpapi's Principal context; every other path falls through to the
	// strategy handler chain.
	// CORS: the host-wide cors.New is wrapped around the strategy handler
	// chain above, but agentMount dispatches /v1/agent/* to a separate
	// subtree that never sees those CORS headers. Without an OPTIONS
	// preflight response the browser blocks every credentialed POST
	// (provider-config, sessions, messages, etc.) with a generic
	// "Failed to fetch" — even when the request would otherwise be
	// allowed. Wrap the agent subtree with the same CORS middleware
	// (when configured) so OPTIONS preflights return 204 with the
	// right Allow-* headers before requireAuth rejects them.
	agentHandler := strategyhttp.RequireAuth(keyProvisioner, agentPrincipalBridge(agentRuntime))
	if *corsAllowedOrigins != "" {
		agentHandler = cors.New(*corsAllowedOrigins)(agentHandler)
	}
	wrappedHandler = agentMount{
		fallback: wrappedHandler,
		agent:    agentHandler,
	}

	server := &http.Server{
		Addr:              *addr,
		Handler:           wrappedHandler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second) //nolint:mnd
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("strategy server shutdown failed", "err", err)
		}
	}()

	slog.Info("strategy server starting", "addr", *addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("strategy server exited", "err", err)
		os.Exit(1)
	}
	go func() {
		wg.Wait()
		close(errCh)
	}()
	for err := range errCh {
		if err != nil {
			slog.Error("strategy server background worker exited", "err", err)
			os.Exit(1)
		}
	}
	slog.Info("strategy server stopped")
}

// retentionLoop purges notification_log rows older than 24h, once on
// startup and then every hour until ctx is cancelled.
func retentionLoop(ctx context.Context, bus *notifications.Bus, log *slog.Logger) {
	const age = 24 * time.Hour
	if n, err := bus.DeleteOlderThan(ctx, age); err != nil {
		log.Warn("notification log retention failed", "err", err)
	} else if n > 0 {
		log.Info("notification log retention purged rows on startup", "count", n)
	}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n, err := bus.DeleteOlderThan(ctx, age); err != nil {
				log.Warn("notification log retention failed", "err", err)
			} else if n > 0 {
				log.Info("notification log retention purged rows", "count", n)
			}
		}
	}
}

// notificationsRouter dispatches /v1/notifications/ws to a sub-mux that
// owns the WebSocket route, and falls through to fallback for every other
// path. The sub-mux only registers the WS endpoint, so the router
// forwards the request directly without an intermediate response
// recorder: the recorder would shadow http.Hijacker and break
// websocket.Accept.
type notificationsRouter struct {
	fallback http.Handler
	sub      *http.ServeMux
}

func (r notificationsRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.URL.Path != "/v1/notifications/ws" {
		r.fallback.ServeHTTP(w, req)
		return
	}
	// Populate the request context with credentials so the WebSocket
	// handler's ResolveUserID callback can read them via
	// authctx.AuthInfoFromContext. Precedence: Authorization header >
	// ?x-api-key= > ?token=. The query parameters are fallbacks for
	// clients that cannot set request headers on the WS handshake.
	// tenant-id is optional: taken from the request header or, failing
	// that, the tenant-id query parameter (browsers cannot set headers
	// on the WS handshake). DORA resolves the Firebase project — and
	// thus the JWT issuer/audience — per tenant, so tenant-scoped tokens
	// fail validation without it. Forwarded to DORA when present,
	// otherwise omitted.
	ctx := req.Context()
	if newCtx, ok := authContextFromHeader(ctx, req.Header.Get("Authorization"), tenantIDFromRequest(req)); ok {
		ctx = newCtx
	} else if key := req.URL.Query().Get("x-api-key"); key != "" {
		ctx = authctx.WithAuthInfo(ctx, authctx.AuthInfo{APIKey: key, TenantID: tenantIDFromRequest(req)})
	} else if tok := req.URL.Query().Get("token"); tok != "" {
		// Browsers cannot set the Authorization header on a WebSocket
		// handshake, so the session JWT travels as ?token=. GetUserID
		// validates it against DORA /v1/user/self directly.
		ctx = authctx.WithAuthInfo(ctx, authctx.AuthInfo{BearerToken: tok, TenantID: tenantIDFromRequest(req)})
	}
	r.sub.ServeHTTP(w, req.WithContext(ctx))
}

// tenantIDFromRequest returns the request's tenant id: the tenant-id
// header when set, else the tenant-id query parameter (the same fallback
// DORA itself accepts). Empty when neither is present; the WS router then
// treats the call as having no tenant configured.
func tenantIDFromRequest(req *http.Request) string {
	if v := strings.TrimSpace(req.Header.Get(strategyhttp.TenantIDHeader)); v != "" {
		return v
	}
	return strings.TrimSpace(req.URL.Query().Get("tenant-id"))
}

// authContextFromHeader returns a context that carries the credentials
// extracted from the supplied Authorization header, using the same
// ApiKey/Bearer scheme recognition as strategy/http.requireAuth. The
// tenant id is optional — when empty it is simply omitted from the
// downstream AuthInfo. The second return value is false when the
// Authorization scheme is unrecognised or the credential is empty.
func authContextFromHeader(ctx context.Context, authHeader, tenantID string) (context.Context, bool) {
	switch {
	case strings.HasPrefix(authHeader, "ApiKey "):
		key := strings.TrimPrefix(authHeader, "ApiKey ")
		if key == "" {
			return ctx, false
		}
		return authctx.WithAuthInfo(ctx, authctx.AuthInfo{APIKey: key, TenantID: tenantID}), true
	case strings.HasPrefix(authHeader, "Bearer "):
		token := strings.TrimPrefix(authHeader, "Bearer ")
		if token == "" {
			return ctx, false
		}
		return authctx.WithAuthInfo(ctx, authctx.AuthInfo{BearerToken: token, TenantID: tenantID}), true
	}
	return ctx, false
}

func setLogLevel(flagValue string) {
	raw := flagValue
	if raw == "" {
		raw = os.Getenv("LOG_LEVEL")
	}
	if raw == "" {
		return
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(raw)); err != nil {
		fmt.Fprintf(os.Stderr, "warning: invalid log level %q, using default\n", raw)
		return
	}

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func optionalEnvValue(value string) string {
	if value == "not-configured" {
		return ""
	}
	return value
}

func envOrBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	return v == "true" || v == "1" || v == "yes"
}

func envOrInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	var n int
	if _, err := fmt.Sscanf(v, "%d", &n); err != nil {
		return fallback
	}
	return n
}

func envOrFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	var f float64
	if _, err := fmt.Sscanf(v, "%f", &f); err != nil {
		return fallback
	}
	return f
}

// agentPrincipalBridge forwards the host-authenticated caller into the
// agent httpapi's identity model. It runs inside the strategyhttp
// .RequireAuth wrapper, so by the time it executes the request context
// already carries the verified Dora user ID and the parsed credentials.
// The bridge reads both and re-injects them via the agent httpapi's
// WithPrincipal / PrincipalMiddleware — the same identity-injection path
// the httpapi tests use — so the agent handlers see a Principal without
// the agent package performing any authentication of its own.
func agentPrincipalBridge(rt *agentwiring.Runtime) http.Handler {
	inner := rt.Server.RoutesAt("/v1/agent")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userID, ok := strategyhttp.DoraUserIDFromContext(r.Context())
		if !ok {
			http.Error(w, "unauthorised", http.StatusUnauthorized)
			return
		}
		info, _ := authctx.AuthInfoFromContext(r.Context())
		// Ensure the local user mirror exists before any per-user
		// handler runs. The host's requireAuth resolved userID but
		// never inserted into agent.users — every downstream table
		// (provider_configs, sessions, strategies, etc.) FKs that
		// row, so the first authenticated write fails with a
		// constraint violation unless we upsert here. Mirrors the
		// original dora-agent AuthMiddleware's Ensure step.
		if err := rt.EnsurePrincipal(r.Context(), userID, info.TenantID); err != nil {
			slog.Error("agent ensure principal failed", "user_id", userID, "error", err)
			http.Error(w, "auth service unavailable", http.StatusBadGateway)
			return
		}
		// Persist the sealed Dora API key for live-deployment crash
		// recovery. Warn-only on failure — the request still works,
		// only the recovery path degrades.
		if err := rt.StorePrincipalKey(r.Context(), userID, info.APIKey); err != nil {
			slog.Warn("agent store principal key failed", "user_id", userID, "error", err)
		}
		principal := agenthttpapi.Principal{UserID: userID, TenantID: info.TenantID}
		agenthttpapi.PrincipalMiddleware(principal, info.APIKey)(inner).ServeHTTP(w, r)
	})
}

// agentMount dispatches /v1/agent/* to the agent runtime's handler chain
// (requireAuth + principal bridge + RoutesAt("/v1/agent")) and every other
// path to the strategy handler chain. A plain prefix dispatch, no response
// recorder: the agent handlers need http.Flusher for SSE and http.Hijacker
// is not used on this subtree.
type agentMount struct {
	fallback http.Handler
	agent    http.Handler
}

func (m agentMount) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/v1/agent/") {
		m.agent.ServeHTTP(w, r)
		return
	}
	m.fallback.ServeHTTP(w, r)
}
