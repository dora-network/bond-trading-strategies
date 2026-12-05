package notifications

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/coder/websocket"
	"github.com/dora-network/bond-trading-strategies/authctx"
)

// ResolveUserID validates the request and returns the DORA user ID the
// client is subscribing to. The implementation should be the same
// requireAuth path used by the REST handler; this interface is local to
// the package to keep the test hermetic.
type ResolveUserID func(ctx context.Context) (string, error)

// Handler serves GET /v1/notifications/ws.
type Handler struct {
	notifier      Notifier
	resolveUser   ResolveUserID
	log           *slog.Logger
	acceptOptions websocket.AcceptOptions
}

const replayLimit = 1000

func NewHandler(n Notifier, resolve ResolveUserID, opts ...HandlerOption) *Handler {
	h := &Handler{notifier: n, resolveUser: resolve, log: slog.Default()}
	for _, o := range opts {
		o(h)
	}
	return h
}

type HandlerOption func(*Handler)

func WithHandlerLogger(l *slog.Logger) HandlerOption { return func(h *Handler) { h.log = l } }

// WithAcceptOptions configures the WebSocket accept options used
// when accepting the connection. Callers that need to allow
// cross-origin WebSocket upgrades (e.g. browser clients at a
// different origin) should set OriginPatterns or InsecureSkipVerify
// here. An empty AcceptOptions (the default) rejects all
// cross-origin upgrades via the coder/websocket library's CSRF check.
func WithAcceptOptions(opts websocket.AcceptOptions) HandlerOption {
	return func(h *Handler) { h.acceptOptions = opts }
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, ok := authctx.AuthInfoFromContext(r.Context()); !ok {
		authHeader := r.Header.Get("Authorization")
		if !strings.HasPrefix(authHeader, "ApiKey ") && !strings.HasPrefix(authHeader, "Bearer ") {
			h.log.Warn("ws auth failed", "reason", "missing or unsupported credentials", "remote", r.RemoteAddr)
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

	conn, err := websocket.Accept(w, r, &h.acceptOptions)
	if err != nil {
		h.log.Error("websocket accept failed", "err", err, "user_id", userID)
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	ctx := r.Context()
	sub, err := h.notifier.Subscribe(ctx, userID)
	if err != nil {
		h.log.Error("subscribe failed", "err", err, "user_id", userID)
		return
	}
	defer sub.Close()

	if last := r.URL.Query().Get("Last-Event-ID"); last != "" {
		if hist, ok := h.notifier.(replayProvider); ok {
			history, err := hist.Replay(ctx, userID, last, replayLimit)
			if err != nil {
				h.log.Warn("replay failed; starting at live tail", "err", err, "user_id", userID)
			} else {
				for _, evt := range history {
					if err := writeEvent(ctx, conn, evt); err != nil {
						return
					}
				}
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case evt, ok := <-sub.Events():
			if !ok {
				return
			}
			if !typeAllowed(r.URL.Query().Get("types"), evt.Type) {
				continue
			}
			if err := writeEvent(ctx, conn, evt); err != nil {
				return
			}
		}
	}
}

func writeEvent(ctx context.Context, conn *websocket.Conn, evt Event) error {
	payload, err := jsonMarshal(evt)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, payload)
}

func typeAllowed(filter string, t EventType) bool {
	if filter == "" {
		return true
	}
	for want := range strings.SplitSeq(filter, ",") {
		if strings.TrimSpace(want) == string(t) {
			return true
		}
	}
	return false
}

// replayProvider is implemented by Bus so the handler can read history
// without depending on the concrete type. It is internal.
type replayProvider interface {
	Replay(ctx context.Context, userID, afterID string, limit int) ([]Event, error)
}
