// Package hosts holds Go-side implementations of the script.Providers
// capabilities that read banbot storage (research / filter phase). Every
// implementation is bound to explicit runtime dependencies; no package globals.
package hosts

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/script"
	utils2 "github.com/banbox/banexg/utils"
)

const (
	DefaultMaxRowsPerCall = 1000
	DefaultMaxTotalRows   = 200000
	defaultSeriesLimit    = 100
)

// SeriesFunc reads one series page. The default is data.QuerySeries, which
// only reads local storage and never downloads.
type SeriesFunc func(ctx context.Context, args data.SeriesArgs) (*data.SeriesResult, error)

// VolsFunc computes average quote volume per symbol over the last num bars of tf
// ending at endMS. It must not download.
type VolsFunc func(ctx context.Context, symbols []string, tf string, num int, endMS int64) ([]*goods.SymbolVol, error)

// DataDeps are the explicit dependencies of a DataReader.
type DataDeps struct {
	Runtime *data.RuntimeDeps // required unless Series/Symbols are injected
	Clock   func() int64      // fallback AsOf when a request carries none; defaults to Runtime clock
	Series  SeriesFunc        // optional override
	Symbols func(exchange, market string) []*orm.Instrument
	Vols    VolsFunc // optional; default reads 1d bars through Series
	// Exchange/Market default for requests that leave both empty. Market is a market type, or the label of a
	// market of the runtime. A runtime with one market defaults to that market's data venue and type; with
	// several markets an unnamed request searches every market in label order.
	Exchange, Market string
}

// DataOptions bound the cost of one reader (one script call or one task).
type DataOptions struct {
	MaxRowsPerCall int // per Series call; capped at DefaultMaxRowsPerCall
	MaxTotalRows   int // cumulative over the reader's life
}

// DataReader implements script.DataReader.
type DataReader struct {
	deps  DataDeps
	opts  DataOptions
	total atomic.Int64
}

var _ script.DataReader = (*DataReader)(nil)

func NewDataReader(deps DataDeps, opts DataOptions) *DataReader {
	if opts.MaxRowsPerCall <= 0 || opts.MaxRowsPerCall > DefaultMaxRowsPerCall {
		opts.MaxRowsPerCall = DefaultMaxRowsPerCall
	}
	if opts.MaxTotalRows <= 0 {
		opts.MaxTotalRows = DefaultMaxTotalRows
	}
	rt := deps.Runtime
	if deps.Series == nil && rt != nil {
		deps.Series = func(ctx context.Context, args data.SeriesArgs) (*data.SeriesResult, error) {
			return data.QuerySeries(ctx, rt, args)
		}
	}
	if deps.Symbols == nil && rt != nil && rt.Symbols != nil {
		deps.Symbols = func(exchange, market string) []*orm.Instrument {
			return listSymbols(rt.Symbols, runtimeMarkets(rt), exchange, market)
		}
	}
	if deps.Clock == nil && rt != nil && rt.Clock != nil {
		deps.Clock = rt.Clock.TimeMS
	}
	if markets := runtimeMarkets(rt); markets.Len() == 1 && deps.Exchange == "" && deps.Market == "" {
		only := markets.List()[0]
		deps.Exchange, deps.Market = only.DataVenueID(), only.Label
	}
	return &DataReader{deps: deps, opts: opts}
}

// runtimeMarkets returns the markets of the runtime a reader is bound to (nil when it has none).
func runtimeMarkets(rt *data.RuntimeDeps) *exgmarket.Markets {
	if rt == nil {
		return nil
	}
	if rt.Markets.Len() > 0 {
		return rt.Markets
	}
	return rt.Symbols.Markets()
}

// listSymbols is the instrument listing behind a script request:
//   - market is the label of a runtime market (on that venue when exchange is given): the market's instruments;
//   - no exchange: the instruments of the runtime's markets in label order; a runtime without markets lists every
//     cached instrument;
//   - an exchange: the instruments that venue lists.
//
// A market that names no runtime market lists nothing. Each group is sorted by symbol.
func listSymbols(catalog *ormCatalog.Catalog, markets *exgmarket.Markets, exchange, market string) []*orm.Instrument {
	if named := markets.Get(market); named != nil && (exchange == "" || exchange == named.DataVenueID()) {
		return sortedSymbols(catalog.ListMarket(named))
	}
	if market != "" {
		return nil
	}
	if exchange != "" || markets.Len() == 0 {
		return sortedSymbols(catalog.ListVenue(exchange))
	}
	var res []*orm.Instrument
	for _, item := range markets.List() {
		res = append(res, sortedSymbols(catalog.ListMarket(item))...)
	}
	return res
}

func sortedSymbols(m map[int32]*orm.Instrument) []*orm.Instrument {
	res := make([]*orm.Instrument, 0, len(m))
	for _, v := range m {
		res = append(res, v)
	}
	slices.SortFunc(res, func(a, b *orm.Instrument) int { return strings.Compare(a.Symbol, b.Symbol) })
	return res
}

// scope applies the reader's default venue and market to a request that names neither. A request that names
// one of them is taken as written: the other stays open.
func (r *DataReader) scope(exchange, market string) (string, string) {
	if exchange == "" && market == "" {
		return r.deps.Exchange, r.deps.Market
	}
	return exchange, market
}

// RowsRead returns the cumulative number of rows handed to scripts.
func (r *DataReader) RowsRead() int64 { return r.total.Load() }

func (r *DataReader) asOf(ms int64) (int64, error) {
	if ms > 0 {
		return ms, nil
	}
	if r.deps.Clock != nil {
		if now := r.deps.Clock(); now > 0 {
			return now, nil
		}
	}
	return 0, &script.ScriptError{Kind: "runtime", Message: "asof is required for data reads"}
}

func dataMissing(msg string) *script.ScriptError {
	return &script.ScriptError{Kind: "data_missing", Message: msg,
		Hint: "先用 download 任务补数据再重跑", Retry: true}
}

// missingRange is the structured form (pair/tf/range) used when a read comes back empty.
func missingRange(pair, tf string, start, end int64) *script.ScriptError {
	e := script.DataMissing(pair, tf, start, end)
	e.Hint = "先用 download 任务补数据再重跑（本地缺少该区间数据，脚本不会触发下载）"
	return e
}

func (r *DataReader) Series(ctx context.Context, req script.SeriesReq) (*script.SeriesResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.deps.Series == nil || r.deps.Symbols == nil {
		return nil, &script.ScriptError{Kind: "runtime", Message: "data reader is not bound to a runtime"}
	}
	asOf, err := r.asOf(req.AsOfMS)
	if err != nil {
		return nil, err
	}
	if req.Symbol == "" {
		return nil, &script.ScriptError{Kind: "runtime", Message: "symbol is required"}
	}
	source := req.Source
	if source == "" {
		source = orm.SeriesSourceKline
	}
	exchange, market := r.scope(req.Exchange, req.Market)
	sid := int32(0)
	for _, exs := range r.deps.Symbols(exchange, market) {
		if exs.Symbol == req.Symbol {
			sid = exs.ID
			break
		}
	}
	if sid == 0 {
		return nil, dataMissing(fmt.Sprintf("symbol %s not found in %s/%s", req.Symbol, exchange, market))
	}
	limit := req.Limit
	if limit <= 0 {
		limit = defaultSeriesLimit
	}
	limit = min(limit, r.opts.MaxRowsPerCall)
	if left := int64(r.opts.MaxTotalRows) - r.total.Load(); left <= 0 {
		return nil, &script.ScriptError{Kind: "limit", Message: "total data row budget exhausted",
			Hint: "缩小时间范围或减少品种数"}
	} else if int64(limit) > left {
		limit = int(left)
	}
	// PIT: scripts cannot read beyond asof, whatever they pass.
	end := req.EndMS
	if end <= 0 || end > asOf {
		end = asOf
	}
	tfMS := int64(0)
	if req.TimeFrame != "" {
		tfMS = int64(utils2.TFToSecs(req.TimeFrame)) * 1000
	}
	start := req.StartMS
	if start <= 0 && tfMS > 0 {
		// Default to the latest `limit` bars before end. Storage pages are
		// ascending from start and cut at limit, so the window must hold at
		// most `limit` bar slots or the newest bar is the one cut off.
		start = max(1, end-int64(limit)*tfMS)
	}
	if start > 0 && start >= end {
		return &script.SeriesResult{Rows: []map[string]any{}}, nil
	}
	res, qerr := r.deps.Series(ctx, data.SeriesArgs{
		Source: source, SID: sid, TimeFrame: req.TimeFrame, Fields: strings.Join(req.Fields, ","),
		StartMS: start, EndMS: end, Limit: limit,
	})
	if qerr != nil {
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		if errors.Is(qerr, context.Canceled) || errors.Is(qerr, context.DeadlineExceeded) {
			return nil, qerr
		}
		return nil, &script.ScriptError{Kind: "runtime", Message: boundedMsg(qerr.Error())}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := &script.SeriesResult{Rows: make([]map[string]any, 0, len(res.Data))}
	isKline := source == orm.SeriesSourceKline
	for _, row := range res.Data {
		if row == nil {
			continue
		}
		closeMS := row.EndMS
		if closeMS <= 0 {
			closeMS = row.TimeMS
			if isKline && tfMS > 0 {
				closeMS += tfMS
			}
		}
		if closeMS > asOf || row.TimeMS > asOf {
			continue // unfinished or future at asof
		}
		m := make(map[string]any, len(row.Values)+2)
		maps.Copy(m, row.Values) // types and NULL preserved
		if _, ok := m["time"]; !ok {
			m["time"] = row.TimeMS
		}
		if row.EndMS > 0 {
			if _, ok := m["end"]; !ok {
				m["end"] = row.EndMS
			}
		}
		out.Rows = append(out.Rows, m)
	}
	if len(res.Data) >= limit {
		out.Truncated = true
		if last := res.Data[len(res.Data)-1]; last != nil {
			out.NextCursor = last.TimeMS + 1
		}
	}
	if len(out.Rows) == 0 {
		// An empty read is not proof of absence (WAL visibility lags), so
		// the error is retryable and never triggers any cleanup.
		return nil, missingRange(req.Symbol, req.TimeFrame, start, end)
	}
	r.total.Add(int64(len(out.Rows)))
	return out, nil
}

func boundedMsg(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	if r := []rune(line); len(r) > 240 {
		return string(r[:240])
	}
	return line
}

func (r *DataReader) Symbols(ctx context.Context, req script.SymbolsReq) ([]script.SymbolInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.deps.Symbols == nil {
		return nil, &script.ScriptError{Kind: "runtime", Message: "data reader is not bound to a runtime"}
	}
	exchange, market := r.scope(req.Exchange, req.Market)
	var catalog *ormCatalog.Catalog
	if r.deps.Runtime != nil {
		catalog = r.deps.Runtime.Symbols
	}
	limit := req.Limit
	if limit <= 0 || limit > DefaultMaxRowsPerCall {
		limit = DefaultMaxRowsPerCall
	}
	var res []script.SymbolInfo
	for _, exs := range r.deps.Symbols(exchange, market) {
		if req.Quote != "" && exs.Quote != req.Quote {
			continue
		}
		// Exchange is the venue the symbol was listed for, so a script can pass it back: the requested venue,
		// else the instrument's own data venue (the venue of its market); an unbound listing has only the
		// instrument scope to show. Market is the label of the runtime market the instrument belongs to.
		venue, label := exchange, ""
		if catalog != nil {
			if own := catalog.MarketOf(exs); own != nil {
				label = own.Label
			}
			if venue == "" {
				venue = catalog.VenueOf(exs)
			}
		}
		if venue == "" {
			venue = exs.Scope
		}
		res = append(res, script.SymbolInfo{Exchange: venue, Market: label, Symbol: exs.Symbol, SID: exs.ID})
		if len(res) >= limit {
			break
		}
	}
	return res, nil
}

func (r *DataReader) RankByVolume(ctx context.Context, req script.RankReq) ([]script.RankRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	asOf, err := r.asOf(req.AsOfMS)
	if err != nil {
		return nil, err
	}
	days := req.Days
	if days <= 0 {
		days = 30
	}
	if days > 365 {
		days = 365
	}
	syms, err := r.Symbols(ctx, script.SymbolsReq{Exchange: req.Exchange, Market: req.Market})
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(syms))
	for _, s := range syms {
		names = append(names, s.Symbol)
	}
	vols := r.deps.Vols
	if vols == nil {
		vols = func(ctx context.Context, symbols []string, tf string, num int, endMS int64) ([]*goods.SymbolVol, error) {
			return r.readVols(ctx, req.Exchange, req.Market, symbols, tf, num, endMS)
		}
	}
	items, verr := vols(ctx, names, "1d", days, asOf)
	if verr != nil {
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		return nil, dataMissing(boundedMsg(verr.Error()))
	}
	slices.SortFunc(items, func(a, b *goods.SymbolVol) int {
		if a.Vol != b.Vol {
			if a.Vol > b.Vol {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Symbol, b.Symbol)
	})
	topN := req.TopN
	if topN <= 0 || topN > len(items) {
		topN = len(items)
	}
	rows := make([]script.RankRow, 0, topN)
	for i, it := range items[:topN] {
		rows = append(rows, script.RankRow{Symbol: it.Symbol, Value: it.Vol, Rank: i + 1})
	}
	return rows, nil
}

// readVols is the default no-download volume ranking: mean(close*volume) over
// the last num finished bars, skipping symbols with fewer than num bars (same
// rule as goods.GetSymbolVols).
func (r *DataReader) readVols(ctx context.Context, exchange, market string, symbols []string, tf string, num int, endMS int64) ([]*goods.SymbolVol, error) {
	var res []*goods.SymbolVol
	for _, sym := range symbols {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.total.Load() >= int64(r.opts.MaxTotalRows) {
			return nil, &script.ScriptError{Kind: "limit", Message: "total data row budget exhausted"}
		}
		out, err := r.Series(ctx, script.SeriesReq{Source: orm.SeriesSourceKline, Exchange: exchange, Market: market, Symbol: sym, TimeFrame: tf,
			Limit: num, AsOfMS: endMS, Fields: []string{"close", "volume"}})
		if err != nil {
			var se *script.ScriptError
			if errors.As(err, &se) && se.Kind == "data_missing" {
				continue
			}
			return nil, err
		}
		if len(out.Rows) < num {
			continue
		}
		rows := out.Rows[len(out.Rows)-num:]
		total := 0.0
		for _, row := range rows {
			c, ok1 := toFloat(row["close"])
			v, ok2 := toFloat(row["volume"])
			if ok1 && ok2 {
				total += c * v
			}
		}
		price, _ := toFloat(rows[len(rows)-1]["close"])
		if vol := total / float64(num); vol > 0 {
			res = append(res, &goods.SymbolVol{Symbol: sym, Vol: vol, Price: price})
		}
	}
	if len(res) == 0 {
		return nil, errors.New("no volume data found; download daily bars first")
	}
	return res, nil
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	}
	return 0, false
}

// GoodsVols adapts goods.GetSymbolVols for hosts whose runtime
// is a no-download backtest (the only policy under which that function is
// guaranteed not to download). Any other runtime gets an error, so callers
// fall back to the default read-only ranking.
func GoodsVols(deps *goods.FilterContext) VolsFunc {
	return func(ctx context.Context, symbols []string, tf string, num int, endMS int64) ([]*goods.SymbolVol, error) {
		if deps == nil || deps.Core == nil || deps.ConfigView() == nil || !deps.Core.IsBacktest() || !deps.ConfigView().BTNoKlineDownload {
			return nil, errors.New("goods volume ranking may download; only allowed in no-download backtest runtimes")
		}
		res, e := goods.GetSymbolVols(deps, symbols, tf, num, endMS, false)
		if e != nil {
			return nil, e
		}
		return res, nil
	}
}
