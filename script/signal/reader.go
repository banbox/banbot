package signal

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
)

// scriptBarReader reads the latest CLOSED bars for an arbitrary {pair, tf} at
// run time, without touching the strategy subscriptions.
//
//  1. Local storage first (script.DataReader, never downloads). Pairs the
//     spider already collects are written there, so the normal case costs one
//     local query and no exchange request.
//  2. If the expected bar is still missing fetchAfter after the first miss
//     (a pair nobody subscribes to, or a stalled spider), the window is read
//     once per {pair, tf, bar} from the exchange REST API. The result is only
//     returned to the script; nothing is written to the kline tables, so there
//     is no WAL visibility race and no storage side effect.
//
// REST calls go through the exchange's own rate limiter and are additionally
// bounded by gate (concurrent) and one attempt per bar.
type scriptBarReader struct {
	local      func() script.DataReader
	rest       RestFetch
	history    bool
	now        func() time.Time
	fetchAfter time.Duration
	gate       chan struct{}

	mu    sync.Mutex
	first map[string]missInfo // first miss per bar
	tried map[string]bool     // REST attempted per bar
}

type missInfo struct {
	at   time.Time
	open int64
}

// RestFetch reads the closed bars of [startMS, endMS) from the exchange.
type RestFetch func(ctx context.Context, pair, tf string, startMS, endMS int64) ([]*banexg.Kline, error)

// NewBarReader reads live bars: local storage first, then REST once a bar stays missing.
func NewBarReader(local func() script.DataReader, rest RestFetch) BarReader {
	return newBarReader(local, rest)
}

// NewHistoryReader reads past windows (replay): local storage, completed from REST when it holds less than asked.
// Rows are returned even when fewer than limit or ending before the expected bar.
func NewHistoryReader(local func() script.DataReader, rest RestFetch) BarReader {
	b := newBarReader(local, rest)
	b.history = true
	return b
}

func newBarReader(local func() script.DataReader, rest RestFetch) *scriptBarReader {
	return &scriptBarReader{
		local: local, rest: rest, now: time.Now, fetchAfter: 5 * time.Second,
		gate: make(chan struct{}, 2), first: map[string]missInfo{}, tried: map[string]bool{},
	}
}

func (b *scriptBarReader) ClosedBars(ctx context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	tfMS, terr := TFMillis(tf)
	if terr != nil || pair == "" {
		return nil, fmt.Errorf("invalid pair/timeframe %q %q", pair, tf)
	}
	limit = max(limit, 1)
	if b.history {
		return b.readHistory(ctx, pair, tf, open, tfMS, limit)
	}
	rows, err := b.readLocal(ctx, pair, tf, open, tfMS, limit)
	if err == nil {
		b.forget(pair, tf, open)
		return rows, nil
	}
	if !errors.Is(err, ErrDataNotReady) || b.rest == nil {
		return nil, err
	}
	key := fmt.Sprintf("%s|%s|%d", pair, tf, open)
	b.mu.Lock()
	info, seen := b.first[key]
	if !seen {
		info = missInfo{at: b.now(), open: open}
		b.first[key] = info
		b.prune(open)
	}
	due := b.now().Sub(info.at) >= b.fetchAfter && !b.tried[key]
	if due {
		b.tried[key] = true
	}
	b.mu.Unlock()
	if !due {
		return nil, ErrDataNotReady
	}
	return b.readRest(ctx, pair, tf, open, tfMS, limit)
}

func (b *scriptBarReader) readLocal(ctx context.Context, pair, tf string, open, tfMS int64, limit int) ([]map[string]any, error) {
	res, err := b.local().Series(ctx, script.SeriesReq{
		Symbol: pair, TimeFrame: tf, EndMS: open + tfMS, AsOfMS: open + tfMS, Limit: limit,
	})
	if err != nil {
		var se *script.ScriptError
		if errors.As(err, &se) && se.Kind == "data_missing" {
			return nil, ErrDataNotReady
		}
		return nil, err
	}
	if res == nil || len(res.Rows) == 0 {
		return nil, ErrDataNotReady
	}
	if ts, _ := res.Rows[len(res.Rows)-1]["time"].(int64); ts != open {
		return nil, ErrDataNotReady
	}
	return res.Rows, nil
}

func (b *scriptBarReader) readRest(ctx context.Context, pair, tf string, open, tfMS int64, limit int) ([]map[string]any, error) {
	select {
	case b.gate <- struct{}{}:
		defer func() { <-b.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	rows, err := b.fetchRest(ctx, pair, tf, open, tfMS, limit)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 || rows[len(rows)-1]["time"] != open {
		return nil, ErrDataNotReady
	}
	return rows, nil
}

func (b *scriptBarReader) readHistory(ctx context.Context, pair, tf string, open, tfMS int64, limit int) ([]map[string]any, error) {
	var rows []map[string]any
	res, err := b.local().Series(ctx, script.SeriesReq{Symbol: pair, TimeFrame: tf, EndMS: open + tfMS, AsOfMS: open + tfMS, Limit: limit})
	if err == nil && res != nil {
		rows = res.Rows
	}
	if len(rows) >= limit && rows[len(rows)-1]["time"] == open || b.rest == nil {
		if len(rows) == 0 {
			return nil, ErrDataNotReady
		}
		return rows, nil
	}
	fetched, ferr := b.fetchRest(ctx, pair, tf, open, tfMS, limit)
	if len(fetched) > len(rows) {
		return fetched, nil
	}
	if len(rows) == 0 {
		if ferr == nil {
			ferr = ErrDataNotReady
		}
		return nil, ferr
	}
	return rows, nil
}

func (b *scriptBarReader) fetchRest(ctx context.Context, pair, tf string, open, tfMS int64, limit int) ([]map[string]any, error) {
	start := open - int64(limit-1)*tfMS
	bars, err := b.rest(ctx, pair, tf, start, open+tfMS)
	if err != nil {
		return nil, fmt.Errorf("%w: exchange fetch: %v", ErrDataNotReady, err)
	}
	slices.SortFunc(bars, func(x, y *banexg.Kline) int {
		switch {
		case x.Time < y.Time:
			return -1
		case x.Time > y.Time:
			return 1
		}
		return 0
	})
	rows := make([]map[string]any, 0, len(bars))
	for _, k := range bars {
		if k == nil || k.Time > open || k.Time < start || (len(rows) > 0 && rows[len(rows)-1]["time"] == k.Time) {
			continue
		}
		row := orm.NewDataSeriesFromKline(nil, tf, k, nil, false, true).Values
		row["time"] = k.Time
		rows = append(rows, row)
	}
	return rows, nil
}

func (b *scriptBarReader) forget(pair, tf string, open int64) {
	key := fmt.Sprintf("%s|%s|%d", pair, tf, open)
	b.mu.Lock()
	delete(b.first, key)
	delete(b.tried, key)
	b.mu.Unlock()
}

// prune drops bookkeeping of bars older than a day relative to open.
func (b *scriptBarReader) prune(open int64) {
	if len(b.first) < 1024 {
		return
	}
	for k, info := range b.first {
		if info.open < open-86400000 {
			delete(b.first, k)
			delete(b.tried, k)
		}
	}
}
