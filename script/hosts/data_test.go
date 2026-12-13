package hosts

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/errs"
)

const minute = int64(60_000)

func testSymbols(string, string) []*orm.Instrument {
	return []*orm.Instrument{
		{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 2, Scope: "binance", Kind: orm.KindPerp, Symbol: "ETH/USDT:USDT", Base: "ETH", Quote: "USDT", Settle: "USDT"},
	}
}

func newTestReader(fn SeriesFunc, opts DataOptions) *DataReader {
	return NewDataReader(DataDeps{Series: fn, Symbols: testSymbols, Exchange: "binance", Market: "linear"}, opts)
}

func bars(from, n int64) []*orm.DataSeries {
	res := make([]*orm.DataSeries, 0, n)
	for i := int64(0); i < n; i++ {
		res = append(res, &orm.DataSeries{TimeMS: from + i*minute, Values: map[string]any{
			"close": float64(i), "volume": 1.5, "note": nil, "cnt": int64(i)}})
	}
	return res
}

func dataErrKind(err error) string {
	var se *script.ScriptError
	if errors.As(err, &se) {
		return se.Kind
	}
	return ""
}

func TestSeriesClampsEndToAsOf(t *testing.T) {
	var got data.SeriesArgs
	r := newTestReader(func(_ context.Context, a data.SeriesArgs) (*data.SeriesResult, error) {
		got = a
		return &data.SeriesResult{Data: bars(0, 10)}, nil
	}, DataOptions{})
	asOf := 5 * minute
	res, err := r.Series(t.Context(), script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m",
		StartMS: 0, EndMS: 100 * minute, AsOfMS: asOf})
	if err != nil {
		t.Fatal(err)
	}
	if got.EndMS != asOf || got.SID != 1 {
		t.Fatalf("end not clamped / sid wrong: %+v", got)
	}
	// Bars closing after asof (open 5m closes 6m, ...) are dropped even if storage returned them.
	for _, row := range res.Rows {
		if row["time"].(int64)+minute > asOf {
			t.Fatalf("row beyond asof leaked: %v", row)
		}
	}
	if len(res.Rows) != 5 {
		t.Fatalf("want 5 rows, got %d", len(res.Rows))
	}
}

func TestSeriesPreservesValuesAndNull(t *testing.T) {
	r := newTestReader(func(context.Context, data.SeriesArgs) (*data.SeriesResult, error) {
		return &data.SeriesResult{Data: bars(0, 2)}, nil
	}, DataOptions{})
	res, err := r.Series(t.Context(), script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m", AsOfMS: 10 * minute})
	if err != nil {
		t.Fatal(err)
	}
	row := res.Rows[1]
	if v, ok := row["note"]; !ok || v != nil {
		t.Fatalf("NULL not preserved: %v", row)
	}
	if _, ok := row["cnt"].(int64); !ok {
		t.Fatalf("int64 type lost: %T", row["cnt"])
	}
}

func TestSeriesMissingData(t *testing.T) {
	r := newTestReader(func(context.Context, data.SeriesArgs) (*data.SeriesResult, error) {
		return &data.SeriesResult{}, nil
	}, DataOptions{})
	_, err := r.Series(t.Context(), script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m", AsOfMS: 10 * minute})
	var se *script.ScriptError
	if !errors.As(err, &se) || se.Kind != "data_missing" || se.Hint == "" || !se.Retry {
		t.Fatalf("want retryable data_missing with hint, got %v", err)
	}
	_, err = r.Series(t.Context(), script.SeriesReq{Symbol: "NOPE/USDT", TimeFrame: "1m", AsOfMS: 10 * minute})
	if dataErrKind(err) != "data_missing" {
		t.Fatalf("unknown symbol must be data_missing, got %v", err)
	}
}

func TestSeriesLimits(t *testing.T) {
	var lim int
	r := newTestReader(func(_ context.Context, a data.SeriesArgs) (*data.SeriesResult, error) {
		lim = a.Limit
		return &data.SeriesResult{Data: bars(0, int64(a.Limit))}, nil
	}, DataOptions{MaxTotalRows: 1500})
	req := script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m", Limit: 50000, AsOfMS: 100000 * minute}
	res, err := r.Series(t.Context(), req)
	if err != nil || lim != DefaultMaxRowsPerCall || !res.Truncated || res.NextCursor == 0 {
		t.Fatalf("per-call cap: lim=%d res=%+v err=%v", lim, res, err)
	}
	// Second call is limited by the remaining total budget (500).
	if _, err = r.Series(t.Context(), req); err != nil || lim != 500 {
		t.Fatalf("total budget clamp: lim=%d err=%v", lim, err)
	}
	if _, err = r.Series(t.Context(), req); dataErrKind(err) != "limit" {
		t.Fatalf("exhausted budget must be limit error, got %v", err)
	}
}

func TestSeriesCancel(t *testing.T) {
	r := newTestReader(func(ctx context.Context, _ data.SeriesArgs) (*data.SeriesResult, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}, DataOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Series(ctx, script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m", AsOfMS: minute * 10}); !errors.Is(err, context.Canceled) {
		t.Fatalf("want canceled, got %v", err)
	}
	// Cancellation that happens inside the read surfaces as ctx error, not data_missing.
	ctx2, cancel2 := context.WithCancel(t.Context())
	r2 := newTestReader(func(ctx context.Context, _ data.SeriesArgs) (*data.SeriesResult, error) {
		cancel2()
		return nil, errors.New("read failed: context canceled")
	}, DataOptions{})
	if _, err := r2.Series(ctx2, script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m", AsOfMS: minute * 10}); !errors.Is(err, context.Canceled) {
		t.Fatalf("want canceled, got %v", err)
	}
}

func TestSeriesRequiresAsOf(t *testing.T) {
	r := newTestReader(func(context.Context, data.SeriesArgs) (*data.SeriesResult, error) {
		t.Fatal("must not read without asof")
		return nil, nil
	}, DataOptions{})
	if _, err := r.Series(t.Context(), script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m"}); dataErrKind(err) != "runtime" {
		t.Fatalf("want runtime error, got %v", err)
	}
}

func TestSymbolsAndRank(t *testing.T) {
	r := NewDataReader(DataDeps{Symbols: testSymbols, Exchange: "binance", Market: "linear",
		Vols: func(_ context.Context, syms []string, tf string, num int, end int64) ([]*goods.SymbolVol, error) {
			if end != 7 || tf != "1d" || num != 3 || len(syms) != 2 {
				t.Fatalf("bad vols args %v %s %d %d", syms, tf, num, end)
			}
			return []*goods.SymbolVol{{Symbol: "ETH/USDT:USDT", Vol: 5}, {Symbol: "BTC/USDT:USDT", Vol: 9}}, nil
		}}, DataOptions{})
	syms, err := r.Symbols(t.Context(), script.SymbolsReq{})
	if err != nil || len(syms) != 2 || syms[0].SID != 1 {
		t.Fatalf("symbols: %v %v", syms, err)
	}
	rows, err := r.RankByVolume(t.Context(), script.RankReq{Days: 3, TopN: 1, AsOfMS: 7})
	if err != nil || len(rows) != 1 || rows[0].Symbol != "BTC/USDT:USDT" || rows[0].Rank != 1 {
		t.Fatalf("rank: %v %v", rows, err)
	}
}

func TestRankDefaultReadsDailyBarsWithPIT(t *testing.T) {
	var ends []int64
	r := newTestReader(func(_ context.Context, a data.SeriesArgs) (*data.SeriesResult, error) {
		ends = append(ends, a.EndMS)
		n := int64(a.Limit)
		out := make([]*orm.DataSeries, 0, n)
		for i := int64(0); i < n; i++ {
			out = append(out, &orm.DataSeries{TimeMS: i * 86400_000, Values: map[string]any{"close": 2.0, "volume": float64(a.SID)}})
		}
		return &data.SeriesResult{Data: out}, nil
	}, DataOptions{})
	rows, err := r.RankByVolume(t.Context(), script.RankReq{Days: 2, AsOfMS: 10 * 86400_000})
	if err != nil || len(rows) != 2 || rows[0].Symbol != "ETH/USDT:USDT" || rows[0].Value != 4 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	for _, e := range ends {
		if e > 10*86400_000 {
			t.Fatalf("end beyond asof: %d", e)
		}
	}
}

func TestGoodsVolsRefusesDownloadCapableRuntime(t *testing.T) {
	if _, err := GoodsVols(&goods.FilterContext{
		Env: &rtenv.Env{},
	})(t.Context(), nil, "1d", 1, 1); err == nil {
		t.Fatal("must refuse a runtime that may download")
	}
}

func TestOrdersQuerier(t *testing.T) {
	var got ormo.GetOrdersArgs
	q := NewQuerier(QueryDeps{Orders: func(_ context.Context, a ormo.GetOrdersArgs) ([]*ormo.InOutOrder, *errs.Error) {
		got = a
		return []*ormo.InOutOrder{{IOrder: &ormo.IOrder{ID: 7, Symbol: "BTC/USDT"}}}, nil
	}})
	rows, err := q.Orders(t.Context(), map[string]any{"task_id": float64(3), "pairs": []any{"BTC/USDT"}, "limit": float64(99999)})
	if err != nil || len(rows) != 1 {
		t.Fatalf("orders: %v %v", rows, err)
	}
	if got.TaskID != 3 || got.MaxRows != DefaultOrderMaxRows || got.Limit != DefaultMaxRowsPerCall || len(got.Pairs) != 1 {
		t.Fatalf("args: %+v", got)
	}
	if _, err = q.Positions(t.Context(), "a"); dataErrKind(err) != "runtime" {
		t.Fatalf("positions must be unavailable: %v", err)
	}
	if _, err = q.Balance(t.Context(), "a"); dataErrKind(err) != "runtime" {
		t.Fatalf("balance must be unavailable: %v", err)
	}
}

func TestOrdersReadLimitAndCancel(t *testing.T) {
	q := NewQuerier(QueryDeps{Orders: func(context.Context, ormo.GetOrdersArgs) ([]*ormo.InOutOrder, *errs.Error) {
		return nil, errs.New(1, ormo.ErrOrderReadLimit)
	}})
	if _, err := q.Orders(t.Context(), nil); dataErrKind(err) != "limit" {
		t.Fatalf("want limit, got %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := q.Orders(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("want canceled, got %v", err)
	}
}

func TestOrdersPointInTimeWithAsOf(t *testing.T) {
	var got ormo.GetOrdersArgs
	mk := func(id int64, enter, exit int64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Symbol: "BTC/USDT", EnterAt: enter, ExitAt: exit}}
	}
	q := NewQuerier(QueryDeps{AsOfMS: 1000, Orders: func(_ context.Context, a ormo.GetOrdersArgs) ([]*ormo.InOutOrder, *errs.Error) {
		got = a
		return []*ormo.InOutOrder{
			mk(1, 100, 500),   // closed before asof: visible
			mk(2, 900, 1500),  // exits after asof: must not leak
			mk(3, 1200, 1300), // entered after asof: must not leak
		}, nil
	}})
	rows, err := q.Orders(t.Context(), map[string]any{"close_before": float64(5000)})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || int(rows[0]["id"].(float64)) != 1 {
		t.Fatalf("only the order closed before asof may be visible: %v", rows)
	}
	if got.CloseBefore != 1000 {
		t.Fatalf("close_before must be clamped to asof, got %d", got.CloseBefore)
	}
}

// A bare "latest N bars" request must return the NEWEST N closed bars, even
// though the storage page is ascending from start and cut at limit.
func TestSeriesDefaultWindowReturnsLatestBars(t *testing.T) {
	const tf = minute
	r := newTestReader(func(_ context.Context, a data.SeriesArgs) (*data.SeriesResult, error) {
		// ascending, start inclusive, end exclusive, cut at Limit (storage semantics)
		var out []*orm.DataSeries
		for ts := int64(0); ts < 100*tf; ts += tf {
			if ts >= a.StartMS && ts < a.EndMS {
				out = append(out, &orm.DataSeries{TimeMS: ts, Values: map[string]any{"close": float64(ts / tf)}})
			}
		}
		if a.Limit > 0 && len(out) > a.Limit {
			out = out[:a.Limit]
		}
		return &data.SeriesResult{Data: out}, nil
	}, DataOptions{})
	asOf := 50 * tf // bar opening at 49m closes exactly at asof and is visible
	res, err := r.Series(t.Context(), script.SeriesReq{Symbol: "BTC/USDT:USDT", TimeFrame: "1m", Limit: 5, AsOfMS: asOf})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 5 {
		t.Fatalf("want 5 rows, got %d: %v", len(res.Rows), res.Rows)
	}
	if last := res.Rows[len(res.Rows)-1]["time"].(int64); last != 49*tf {
		t.Fatalf("newest closed bar must be last, got time %d", last)
	}
	if first := res.Rows[0]["time"].(int64); first != 45*tf {
		t.Fatalf("window must be the latest 5 bars, first=%d", first)
	}
}
