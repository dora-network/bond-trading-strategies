package notifications_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/dora-network/bond-trading-strategies/notifications"
	"github.com/dora-network/bond-trading-strategies/notifications/notificationsfakes"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandler_RejectsMissingAuth(t *testing.T) {
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(bus, func(_ context.Context) (string, error) {
		return "user-1", nil
	})
	srv := httptest.NewServer(h)
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	wsURL := "ws" + strings.TrimPrefix(u.String(), "http") + "/v1/notifications/ws"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	//nolint:bodyclose // coder/websocket docs: caller never closes resp.Body
	_, _, err := websocket.Dial(ctx, wsURL, nil)
	require.Error(t, err)
}

// publishAndRead publishes evt on the bus and reads it from conn,
// tolerating the upgrade-vs-subscribe race: websocket.Dial returns
// after the server's Accept completes, but the handler's Subscribe
// runs immediately afterwards on the same goroutine. If we publish
// in that window the broadcast fires before our subscriber exists
// and the event is dropped. Keep a single read in flight and retry
// publishing until either the read succeeds or the overall context
// times out; canceling a coder/websocket read context closes the
// connection, so per-read timeouts are not safe here.
func publishAndRead(t *testing.T, ctx context.Context, bus *notifications.Bus, conn *websocket.Conn, evt notifications.Event) notifications.Event {
	t.Helper()
	type readResult struct {
		data []byte
		err  error
	}
	readCh := make(chan readResult, 1)
	go func() {
		_, data, err := conn.Read(ctx)
		readCh <- readResult{data: data, err: err}
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		require.NoError(t, bus.Publish(ctx, evt))

		select {
		case res := <-readCh:
			require.NoError(t, res.err)
			var got notifications.Event
			require.NoError(t, json.Unmarshal(res.data, &got))
			return got
		case <-ctx.Done():
			t.Fatalf("publishAndRead: read never succeeded before parent deadline: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func TestHandler_DeliversLiveEvents(t *testing.T) {
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	_ = (*notificationsfakes.FakeNotifier)(nil)
	h := notifications.NewHandler(bus, func(_ context.Context) (string, error) {
		return "user-1", nil
	})
	srv := httptest.NewServer(h)
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	wsURL := "ws" + strings.TrimPrefix(u.String(), "http") + "/v1/notifications/ws"

	header := http.Header{}
	header.Set("Authorization", "ApiKey test-key")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	//nolint:bodyclose // coder/websocket docs: caller never closes resp.Body
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: header})
	require.NoError(t, err)
	defer conn.Close(websocket.StatusNormalClosure, "")

	evt := notifications.Event{ID: uuid.NewString(), Type: notifications.EventRunStarted, UserID: "user-1", Timestamp: time.Now().UTC()}
	got := publishAndRead(t, ctx, bus, conn, evt)
	assert.Equal(t, evt.ID, got.ID)
}

func TestHandler_FiltersByTypes(t *testing.T) {
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(bus, func(_ context.Context) (string, error) {
		return "user-1", nil
	})
	srv := httptest.NewServer(h)
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	wsURL := "ws" + strings.TrimPrefix(u.String(), "http") + "/v1/notifications/ws?types=run.started"

	header := http.Header{}
	header.Set("Authorization", "ApiKey test-key")
	dialCtx, dialCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer dialCancel()
	//nolint:bodyclose // coder/websocket docs: caller never closes resp.Body
	conn, _, err := websocket.Dial(dialCtx, wsURL, &websocket.DialOptions{HTTPHeader: header})
	require.NoError(t, err)
	defer conn.Close(websocket.StatusNormalClosure, "")
	// Use a long-lived background context for the live session so that
	// short read timeouts do not cancel the server's request context.
	ctx := t.Context()

	filtered := notifications.Event{
		ID:        uuid.NewString(),
		Type:      notifications.EventBacktestStarted,
		UserID:    "user-1",
		Timestamp: time.Now().UTC(),
	}
	require.NoError(t, bus.Publish(ctx, filtered))

	filteredCh := make(chan struct{}, 1)
	go func() {
		_, _, _ = conn.Read(ctx)
		filteredCh <- struct{}{}
	}()
	select {
	case <-filteredCh:
		t.Fatal("client received filtered event")
	case <-time.After(200 * time.Millisecond):
	}

	allowed := notifications.Event{
		ID:        uuid.NewString(),
		Type:      notifications.EventRunStarted,
		UserID:    "user-1",
		Timestamp: time.Now().UTC(),
	}
	require.NoError(t, bus.Publish(ctx, allowed))

	select {
	case <-filteredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("client did not receive allowed event")
	}
}

func TestHandler_AcceptsConfiguredOriginPattern(t *testing.T) {
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(
		bus,
		func(_ context.Context) (string, error) { return "user-1", nil },
		notifications.WithAcceptOptions(websocket.AcceptOptions{
			OriginPatterns: []string{"app.example.com"},
		}),
	)
	srv := httptest.NewServer(h)
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	wsURL := "ws" + strings.TrimPrefix(u.String(), "http") + "/v1/notifications/ws"

	header := http.Header{}
	header.Set("Authorization", "ApiKey test-key")
	header.Set("Origin", "https://app.example.com")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	//nolint:bodyclose // coder/websocket docs: caller never closes resp.Body
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: header})
	require.NoError(t, err)
	defer conn.Close(websocket.StatusNormalClosure, "")

	evt := notifications.Event{ID: uuid.NewString(), Type: notifications.EventRunStarted, UserID: "user-1", Timestamp: time.Now().UTC()}
	got := publishAndRead(t, ctx, bus, conn, evt)
	assert.Equal(t, evt.ID, got.ID)
}

func TestHandler_AcceptsInsecureSkipVerify(t *testing.T) {
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(
		bus,
		func(_ context.Context) (string, error) { return "user-1", nil },
		notifications.WithAcceptOptions(websocket.AcceptOptions{
			InsecureSkipVerify: true,
		}),
	)
	srv := httptest.NewServer(h)
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	wsURL := "ws" + strings.TrimPrefix(u.String(), "http") + "/v1/notifications/ws"

	header := http.Header{}
	header.Set("Authorization", "ApiKey test-key")
	header.Set("Origin", "https://anywhere.example.com")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	//nolint:bodyclose // coder/websocket docs: caller never closes resp.Body
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: header})
	require.NoError(t, err)
	defer conn.Close(websocket.StatusNormalClosure, "")
}

func TestHandler_WarnLogAndBodyOnMissingCredentials(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	bus := notifications.NewBus(&captureLog{}, notifications.NewHub())
	h := notifications.NewHandler(bus, func(_ context.Context) (string, error) {
		return "user-1", nil
	}, notifications.WithHandlerLogger(log))
	srv := httptest.NewServer(h)
	defer srv.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/notifications/ws", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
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

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v1/notifications/ws", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer some-jwt")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	assert.Contains(t, buf.String(), "ws auth failed")
	assert.Contains(t, buf.String(), "dora rejected credential")
}
