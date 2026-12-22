// Package candles provides a daemon that streams real-time candlestick data from the
// DORA WebSocket API and persists each update to the candles_history Postgres table.
package candles

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/govalues/decimal"
	"golang.org/x/sync/errgroup"
)

// Candle represents a single candlestick data point.
type Candle struct {
	OrderBookID    string          `json:"order_book_id"`
	StartTimestamp time.Time       `json:"start_timestamp"`
	Open           decimal.Decimal `json:"open"`
	High           decimal.Decimal `json:"high"`
	Low            decimal.Decimal `json:"low"`
	Close          decimal.Decimal `json:"close"`
	Volume         decimal.Decimal `json:"volume"`
	OpenYTM        decimal.Decimal `json:"open_ytm"`
	HighYTM        decimal.Decimal `json:"high_ytm"`
	LowYTM         decimal.Decimal `json:"low_ytm"`
	CloseYTM       decimal.Decimal `json:"close_ytm"`
}

// StreamCandlesEntry wraps a Candle with its stream timestamp.
//
//nolint:tagliatelle
type StreamCandlesEntry struct {
	Val Candle `json:"Val"`
	//nolint:tagliatelle
	Time time.Time `json:"Time"`
}

// Config holds all settings needed to run the Daemon for candles.
type Config struct {
	// BaseURL is the WebSocket API base URL.
	BaseURL string
	// DBURL is the Postgres connection string.
	DBURL string
	// APIKey is sent as the "api_key" query parameter on the WebSocket URL.
	APIKey string
	// OrderBookIDs is a list of order books to subscribe to.
	OrderBookIDs []string
	// Since optionally requests candles only from this point in time onward.
	Since time.Time
	// Resolution is the candle resolution to subscribe to. One of
	// 1m, 5m, 15m, 1h, 4h, 1d. Empty defaults to 1m (price-daemon's
	// ingestion resolution).
	Resolution Resolution
}

// Resolution is a Dora candle-stream resolution. The closed set Dora
// serves: 1m, 5m, 15m, 1h, 4h, 1d.
type Resolution string

const (
	// Resolution1m is the price-daemon ingestion resolution.
	Resolution1m Resolution = "1m"
	// Resolution5m is breakout's default signal resolution.
	Resolution5m Resolution = "5m"
	// Resolution15m is momentum's default signal resolution.
	Resolution15m Resolution = "15m"
	// Resolution1h is mean-reversion's default signal resolution.
	Resolution1h Resolution = "1h"
	// Resolution4h is an intraday swing resolution.
	Resolution4h Resolution = "4h"
	// Resolution1d is a daily resolution.
	Resolution1d Resolution = "1d"
)

// ValidResolutions lists the closed set Dora serves on the candle stream.
const ValidResolutions = "1m, 5m, 15m, 1h, 4h, 1d"

// Validate reports whether r is a served candle-stream resolution.
func (r Resolution) Validate() error {
	switch r {
	case Resolution1m, Resolution5m, Resolution15m, Resolution1h, Resolution4h, Resolution1d:
		return nil
	}
	return fmt.Errorf("invalid resolution %q (allowed: %s)", string(r), ValidResolutions)
}

// ParseResolution converts a raw string (HTTP payload, env var) into a
// Resolution, rejecting values outside the closed set. Empty input returns
// Resolution1m — the ingestion default.
func ParseResolution(s string) (Resolution, error) {
	r := Resolution(strings.TrimSpace(s))
	if r == "" {
		return Resolution1m, nil
	}
	if err := r.Validate(); err != nil {
		return "", err
	}
	return r, nil
}

//go:generate go run github.com/maxbrunsfeld/counterfeiter/v6 -generate
//counterfeiter:generate . CandleStore

// CandleStore defines the interface for querying and persisting candles.
type CandleStore interface {
	GetLastTimestamp(ctx context.Context, orderBookID string) (*time.Time, error)
	SaveCandles(ctx context.Context, entries []StreamCandlesEntry) error
	LoadCandles(ctx context.Context, orderBookID string, since, until time.Time) ([]Candle, error)
}
type Handler struct {
	mu          sync.RWMutex
	cfg         Config
	store       CandleStore
	subscribers map[uuid.UUID]chan []StreamCandlesEntry
	onMessage   func()
	ingestion   *ingestion
}

// pushTimeout caps the entire fan-out for one processMessage call.
// One shared deadline (not per-subscriber) bounds total writer
// wait regardless of subscriber count, so Unsubscribe/Subscribe
// can never wait longer than pushTimeout. Var (not const) so
// package tests can shrink it via PushTimeoutForTest (which
// takes pushTimeoutMu, so concurrent fan-out reads in
// processMessage don't race).
//
//nolint:gochecknoglobals // ponytail: constant, not state.
var pushTimeout = 5 * time.Second

// pushTimeoutMu guards pushTimeout against concurrent test
// shrinkage while processMessage reads it on every fan-out.
//
//nolint:gochecknoglobals // ponytail: constant, not state.
var pushTimeoutMu sync.RWMutex

// pushTimeoutFor returns pushTimeout under the read lock so
// concurrent test shrinkage via SetPushTimeoutForTest is
// race-free.
func pushTimeoutFor() time.Duration {
	pushTimeoutMu.RLock()
	defer pushTimeoutMu.RUnlock()
	return pushTimeout
}

// New creates a new candles Handler.
func New(cfg Config, store CandleStore, opts ...func(*Handler)) (*Handler, error) {
	if cfg.Resolution == "" {
		cfg.Resolution = Resolution1m
	}
	if err := cfg.Resolution.Validate(); err != nil {
		return nil, err
	}
	h := &Handler{
		cfg:         cfg,
		store:       store,
		subscribers: make(map[uuid.UUID]chan []StreamCandlesEntry),
	}
	for _, opt := range opts {
		opt(h)
	}
	if h.ingestion != nil && cfg.Resolution != Resolution1m {
		return nil, fmt.Errorf("candle ingestion requires 1m resolution")
	}
	return h, nil
}

func WithMessageHook(onMessage func()) func(*Handler) {
	return func(h *Handler) {
		h.onMessage = onMessage
	}
}

// Subscribe creates a new subscription channel for the given request ID and returns it.
// When the handler receives a new candle update, it sends the entries to the channel.
func (h *Handler) Subscribe(requestID uuid.UUID) (chan []StreamCandlesEntry, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	slog.Info("subscribing to candle updates", "requestID", requestID)
	if _, ok := h.subscribers[requestID]; ok {
		return nil, fmt.Errorf("already subscribed")
	}

	// ponytail: 16 absorbs short bursts; on sustained rate-mismatch
	// the push in processMessage times out and the batch is dropped.
	const subscriberBuffer = 16
	ch := make(chan []StreamCandlesEntry, subscriberBuffer)
	h.subscribers[requestID] = ch
	return ch, nil
}

func (h *Handler) Unsubscribe(requestID uuid.UUID) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	ch, ok := h.subscribers[requestID]
	if !ok {
		return fmt.Errorf("subscriber not found for request ID: %s", requestID)
	}

	close(ch)
	delete(h.subscribers, requestID)
	return nil
}

// Stream opens WebSocket connections for each configured order book and reads
// messages until an error or ctx cancellation.
func (h *Handler) Stream(ctx context.Context) error {
	if h.store == nil {
		return fmt.Errorf("missing candle store")
	}

	if len(h.cfg.OrderBookIDs) == 0 {
		return fmt.Errorf("no order books configured for streaming")
	}

	eg, egCtx := errgroup.WithContext(ctx)

	for _, id := range h.cfg.OrderBookIDs {
		orderBookID := id // capture loop variable
		eg.Go(func() error {
			return h.StreamSingle(egCtx, orderBookID)
		})
	}

	return eg.Wait()
}

// StreamSingle handles the websocket connection and message loop for a single order book.
func (h *Handler) StreamSingle(ctx context.Context, orderBookID string) error {
	lastTimestamp, err := h.store.GetLastTimestamp(ctx, orderBookID)
	if err != nil {
		return fmt.Errorf("get last timestamp for %s: %w", orderBookID, err)
	}

	var streamSince *time.Time
	if lastTimestamp != nil {
		streamSince = lastTimestamp
	} else if !h.cfg.Since.IsZero() {
		streamSince = &h.cfg.Since
	}

	if h.ingestion != nil && streamSince != nil {
		live, err := h.backfill(ctx, orderBookID, *streamSince)
		if err != nil {
			return err
		}
		streamSince = &live
	}

	wsURL, err := h.buildURL(orderBookID, streamSince)
	if err != nil {
		return fmt.Errorf("build ws url for %s: %w", orderBookID, err)
	}

	slog.Info("connecting to candle stream", "order_book_id", orderBookID, "url", h.safeURL(wsURL))

	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial %s: %w", orderBookID, err)
	}
	defer func() {
		if err = conn.CloseNow(); err != nil {
			slog.Error("failed to close candle stream", "order_book_id", orderBookID, "error", err)
		}
	}()

	slog.Info("connected to candle stream", "order_book_id", orderBookID)

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("read %s: %w", orderBookID, err)
		}
		if err := h.processMessage(ctx, orderBookID, data); err != nil {
			if h.ingestion != nil {
				return fmt.Errorf("ingest %s: %w", orderBookID, err)
			}
			slog.Warn("failed to process candle message", "order_book_id", orderBookID, "err", err)
		}
	}
}

// processMessage persists daemon updates synchronously so a failed write
// cannot be skipped by a later update. Strategy handlers fan out as before.
func (h *Handler) processMessage(ctx context.Context, orderBookID string, data []byte) error {
	var entries []StreamCandlesEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	if len(entries) == 0 {
		return nil
	}

	if h.ingestion != nil {
		return h.saveBatch(ctx, entries)
	}

	// Hold the read lock across the entire fan-out so Unsubscribe
	// (which takes the write lock to close + delete) waits for any
	// in-flight send to finish. Without this, a concurrent
	// Unsubscribe can close a channel that processMessage is still
	// sending on, panicking the goroutine. The fan-out also uses a
	// SINGLE shared deadline (pushTimeout) so total writer wait
	// is bounded by one pushTimeout regardless of subscriber
	// count; subscribers beyond the exhausted budget are dropped
	// (warn) — same degradation as before, now with a bounded
	// worst case.
	h.mu.RLock()
	defer h.mu.RUnlock()

	count := len(h.subscribers)
	subs := make([]chan []StreamCandlesEntry, 0, count)
	for _, subCh := range h.subscribers {
		subs = append(subs, subCh)
	}

	slog.Debug("sending candle updates", "order_book_id", orderBookID, "updates", len(entries), "subscribers", count)

	// Bounded push so a slow subscriber can't hold the WS. ONE
	// shared deadline caps the whole fan-out — not per-subscriber —
	// so N stalled sends cost at most pushTimeout, not N*pushTimeout.
	pt := pushTimeoutFor()
	fanoutCtx, cancel := context.WithTimeout(ctx, pt)
	defer cancel()
	for i, subCh := range subs {
		select {
		case <-fanoutCtx.Done():
			slog.Warn("subscriber push timed out",
				"subscriber_index", i, "order_book_id", orderBookID,
				"updates", len(entries), "timeout", pt)
		case subCh <- entries:
		}
	}

	if h.onMessage != nil {
		h.onMessage()
	}

	return nil
}

// buildURL constructs the full WebSocket URL including query parameters.
func (h *Handler) buildURL(orderBookID string, since *time.Time) (string, error) {
	base, err := url.Parse(h.cfg.BaseURL)
	if err != nil {
		return "", fmt.Errorf("parse ws url: %w", err)
	}
	base.Path = fmt.Sprintf("/v1/charts/%s/candle/stream", orderBookID)

	q := base.Query()
	if h.cfg.APIKey != "" {
		q.Set("api_key", h.cfg.APIKey)
	}
	q.Set("resolution", string(h.cfg.Resolution))
	if since != nil && !since.IsZero() {
		q.Set("since", since.UTC().Format(time.RFC3339))
	}
	base.RawQuery = q.Encode()

	return base.String(), nil
}

func (h *Handler) safeURL(rawURL string) string {
	base, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}

	q := base.Query()
	if q.Get("api_key") != "" {
		q.Set("api_key", "***")
	}
	base.RawQuery = q.Encode()

	return base.String()
}
