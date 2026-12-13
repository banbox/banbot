package runtime

import (
	"context"
	"errors"
	"fmt"

	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/script"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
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
	rest       func(ctx context.Context, pair, tf string, startMS, endMS int64) ([]*banexg.Kline, error)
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

func newScriptBarReader(local func() script.DataReader, rest func(context.Context, string, string, int64, int64) ([]*banexg.Kline, error)) *scriptBarReader {
	return &scriptBarReader{
		local: local, rest: rest, now: time.Now, fetchAfter: 5 * time.Second,
		gate: make(chan struct{}, 2), first: map[string]missInfo{}, tried: map[string]bool{},
	}
}

func (b *scriptBarReader) ClosedBars(ctx context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	tfMS, terr := scriptsignal.TFMillis(tf)
	if terr != nil || pair == "" {
		return nil, fmt.Errorf("invalid pair/timeframe %q %q", pair, tf)
	}
	limit = max(limit, 1)
	rows, err := b.readLocal(ctx, pair, tf, open, tfMS, limit)
	if err == nil {
		b.forget(pair, tf, open)
		return rows, nil
	}
	if !errors.Is(err, scriptsignal.ErrDataNotReady) || b.rest == nil {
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
		return nil, scriptsignal.ErrDataNotReady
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
			return nil, scriptsignal.ErrDataNotReady
		}
		return nil, err
	}
	if res == nil || len(res.Rows) == 0 {
		return nil, scriptsignal.ErrDataNotReady
	}
	if ts, _ := res.Rows[len(res.Rows)-1]["time"].(int64); ts != open {
		return nil, scriptsignal.ErrDataNotReady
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
	start := open - int64(limit-1)*tfMS
	bars, err := b.rest(ctx, pair, tf, start, open+tfMS)
	if err != nil {
		return nil, fmt.Errorf("%w: exchange fetch: %v", scriptsignal.ErrDataNotReady, err)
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
	if len(rows) == 0 || rows[len(rows)-1]["time"] != open {
		return nil, scriptsignal.ErrDataNotReady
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

// exchangeRest fetches [start, end) closed bars from the REST API of the pair's data venue (venueOf: the data
// venue of the market that serves the pair, nil when none does).
func exchangeRest(venueOf func(pair string) banexg.Venue, options func() storage.KlineRuntimeOptions) func(context.Context, string, string, int64, int64) ([]*banexg.Kline, error) {
	return func(ctx context.Context, pair, tf string, start, end int64) ([]*banexg.Kline, error) {
		var ex banexg.Venue
		if venueOf != nil {
			ex = venueOf(pair)
		}
		if ex == nil {
			return nil, fmt.Errorf("no market of this runtime serves %s", pair)
		}
		out := make(chan []*banexg.Kline, 8)
		done := make(chan *errs.Error, 1)
		goroutine.Go(ctx, "runtime.exchangeRest", func() {
			done <- download.FetchApiOHLCVWithOptions(ctx, ex, pair, tf, start, end, out, options())
			close(out)
		})
		var all []*banexg.Kline
		for batch := range out {
			all = append(all, batch...)
		}
		if err := <-done; err != nil {
			return nil, err
		}
		return all, nil
	}
}
