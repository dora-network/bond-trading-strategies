package candles

import (
	"context"
	"fmt"
	"time"
)

type ingestion struct {
	fetch   func(context.Context, string, time.Time, time.Time) ([]Candle, error)
	slots   chan struct{}
	onWrite func()
}

// WithIngestion enables the price daemon's one-minute history and live writes.
func WithIngestion(fetch func(context.Context, string, time.Time, time.Time) ([]Candle, error), onWrite func()) func(*Handler) {
	const maxBackfills = 4
	return func(h *Handler) {
		h.ingestion = &ingestion{fetch: fetch, slots: make(chan struct{}, maxBackfills), onWrite: onWrite}
	}
}

// backfill holds a slot only until REST has caught up. Save each page before
// advancing so a retry can resume from the last committed (upsertable) candle.
func (h *Handler) backfill(ctx context.Context, book string, from time.Time) (time.Time, error) {
	select {
	case h.ingestion.slots <- struct{}{}:
		defer func() { <-h.ingestion.slots }()
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}
	const pageSpan = 1000 * time.Minute
	for {
		live := time.Now().UTC().Truncate(time.Minute)
		if !from.Before(live) {
			return from, nil
		}
		// Keep page boundaries on whole candles even for a sub-minute --since.
		end := from.Truncate(time.Minute).Add(pageSpan)
		if end.After(live) {
			end = live
		}
		if err := h.savePage(ctx, book, from, end); err != nil {
			return time.Time{}, fmt.Errorf("backfill %s from %s: %w", book, from, err)
		}
		// Sparse markets can have empty pages. Always advance by time.
		from = end
	}
}

func (h *Handler) savePage(ctx context.Context, book string, start, end time.Time) error {
	const timeout = 30 * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	rows, err := h.ingestion.fetch(ctx, book, start, end)
	if err != nil {
		return err
	}
	entries := make([]StreamCandlesEntry, len(rows))
	for i, row := range rows {
		if row.OrderBookID != book || row.StartTimestamp.Before(start.Truncate(time.Minute)) || !row.StartTimestamp.Before(end) {
			return fmt.Errorf("unexpected candle for %s at %s", row.OrderBookID, row.StartTimestamp)
		}
		entries[i] = StreamCandlesEntry{Time: row.StartTimestamp, Val: row}
	}
	if len(entries) == 0 {
		return nil
	}
	return h.saveBatch(ctx, entries)
}

func (h *Handler) saveBatch(ctx context.Context, entries []StreamCandlesEntry) error {
	if h.onMessage != nil {
		h.onMessage()
	}
	if err := h.store.SaveCandles(ctx, entries); err != nil {
		return fmt.Errorf("save candles: %w", err)
	}
	if h.ingestion.onWrite != nil {
		h.ingestion.onWrite()
	}
	return nil
}
