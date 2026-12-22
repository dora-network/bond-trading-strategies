package candles_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/dora-network/bond-trading-strategies/candles"
	"github.com/dora-network/bond-trading-strategies/candles/candlesfakes"
	"github.com/dora-network/bond-trading-strategies/dora"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBackfillThenStream(t *testing.T) {
	t.Parallel()
	start := time.Now().UTC().Truncate(time.Minute).Add(-2010 * time.Minute)
	store := &candlesfakes.FakeCandleStore{}
	store.GetLastTimestampReturns(&start, nil)
	offset := time.FixedZone("UTC+2", 2*60*60)
	cursor := start
	pages := 0
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := r.URL.Query()
		assert.Equal(t, "1m", q.Get("resolution"))
		switch r.URL.Path {
		case "/v1/charts/book/candle":
			assert.Equal(t, "ApiKey test", r.Header.Get("Authorization"))
			assert.Equal(t, cursor.Format(time.RFC3339), q.Get("start"))
			end, err := time.Parse(time.RFC3339, q.Get("end"))
			if !assert.NoError(t, err) || !assert.True(t, end.After(cursor) && end.Sub(cursor) <= 1000*time.Minute) {
				http.Error(w, "invalid range", 400)
				return
			}
			pages++
			data := []candles.Candle{}
			if pages != 2 { // empty windows must not terminate the backfill
				data = append(data, candles.Candle{OrderBookID: "book", StartTimestamp: cursor.In(offset)})
			}
			cursor = end
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data}))
		case "/v1/charts/book/candle/stream":
			assert.GreaterOrEqual(t, pages, 3)
			assert.Equal(t, pages-1, store.SaveCandlesCallCount())
			assert.Equal(t, cursor.Format(time.RFC3339), q.Get("since"))
			assert.WithinDuration(t, time.Now(), cursor, 2*time.Minute)
			c, err := websocket.Accept(w, r, nil)
			if !assert.NoError(t, err) {
				return
			}
			defer func() { _ = c.CloseNow() }()
			live := candles.Candle{OrderBookID: "book", StartTimestamp: cursor.In(offset)}
			msg, err := json.Marshal([]candles.StreamCandlesEntry{{Time: cursor.In(offset), Val: live}})
			assert.NoError(t, err)
			assert.NoError(t, c.Write(r.Context(), websocket.MessageText, msg))
			_ = c.Close(websocket.StatusNormalClosure, "done")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	h, err := candles.New(candles.Config{BaseURL: "ws" + strings.TrimPrefix(srv.URL, "http")}, store,
		candles.WithIngestion(dora.NewClient("test", srv.URL).MinuteCandles, nil))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = h.StreamSingle(ctx, "book")
	require.Equal(t, websocket.StatusNormalClosure, websocket.CloseStatus(err), "%v", err)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, pages, store.SaveCandlesCallCount())
	for _, idx := range []int{0, pages - 1} {
		_, batch := store.SaveCandlesArgsForCall(idx)
		assert.Equal(t, time.UTC, batch[0].Val.StartTimestamp.Location())
		assert.Equal(t, time.UTC, batch[0].Time.Location())
	}
	_, first := store.SaveCandlesArgsForCall(0)
	require.Equal(t, start, first[0].Val.StartTimestamp)
}

func TestBackfillConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const books = 1000
		started := make(chan string, books)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		fetch := func(ctx context.Context, book string, _, _ time.Time) ([]candles.Candle, error) {
			started <- book
			<-ctx.Done()
			return nil, ctx.Err()
		}
		h, err := candles.New(candles.Config{Since: time.Now().Add(-time.Hour)}, &candlesfakes.FakeCandleStore{}, candles.WithIngestion(fetch, nil))
		require.NoError(t, err)
		for i := range books {
			go func() { assert.ErrorIs(t, h.StreamSingle(ctx, strconv.Itoa(i)), context.Canceled) }()
		}
		synctest.Wait()
		assert.Len(t, started, 4)
		cancel()
	})
}

func TestBackfillRetriesFromCommittedPage(t *testing.T) {
	t.Parallel()
	start := time.Now().UTC().Truncate(time.Minute).Add(-2 * 24 * time.Hour)
	last := start.Add(999 * time.Minute)
	store := &candlesfakes.FakeCandleStore{}
	store.GetLastTimestampReturnsOnCall(1, &last, nil)
	store.SaveCandlesReturnsOnCall(1, assert.AnError)
	var starts []time.Time
	fetch := func(_ context.Context, book string, from, to time.Time) ([]candles.Candle, error) {
		starts = append(starts, from)
		if len(starts) == 3 {
			return nil, context.DeadlineExceeded
		}
		return []candles.Candle{{OrderBookID: book, StartTimestamp: to.Add(-time.Minute)}}, nil
	}
	h, err := candles.New(candles.Config{Since: start}, store, candles.WithIngestion(fetch, nil))
	require.NoError(t, err)
	require.ErrorIs(t, h.StreamSingle(t.Context(), "book"), assert.AnError)
	require.ErrorIs(t, h.StreamSingle(t.Context(), "book"), context.DeadlineExceeded)
	assert.Equal(t, []time.Time{start, last.Add(time.Minute), last.Add(time.Minute)}, starts)
	assert.Equal(t, 2, store.SaveCandlesCallCount())
}

func TestBackfillEmptyWindowCheckpoint(t *testing.T) {
	t.Parallel()
	start := time.Now().UTC().Truncate(time.Minute).Add(-1500 * time.Minute)
	store := &candlesfakes.FakeCandleStore{}
	store.GetLastTimestampReturns(&start, nil)
	var starts []time.Time
	fetch := func(_ context.Context, _ string, from, _ time.Time) ([]candles.Candle, error) {
		starts = append(starts, from)
		if from.Equal(start) {
			return []candles.Candle{}, nil
		}
		return nil, assert.AnError
	}
	newHandler := func() *candles.Handler {
		h, err := candles.New(candles.Config{}, store, candles.WithIngestion(fetch, nil))
		require.NoError(t, err)
		return h
	}
	h := newHandler()
	next := start.Add(1000 * time.Minute)
	for _, tc := range []struct {
		handler *candles.Handler
		book    string
		want    []time.Time
	}{
		{h, "book", []time.Time{start, next}},
		{h, "book", []time.Time{next}},
		{h, "other", []time.Time{start, next}},
		{newHandler(), "book", []time.Time{start, next}},
	} {
		starts = nil
		require.ErrorIs(t, tc.handler.StreamSingle(t.Context(), tc.book), assert.AnError)
		assert.Equal(t, tc.want, starts)
	}
	assert.Zero(t, store.SaveCandlesCallCount())
}
