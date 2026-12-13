package refdata

import (
	"context"
	"math"
	"sort"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Venue greeks (banexg.GreeksFetcher) are an ordinary 1m series, `opt_greeks`, keyed by the option instrument.
// A venue publishes the current snapshot only, so history accumulates from the syncs; a row starts at the
// snapshot minute and is usable from its end. Rows are read as DataSeries.Values.
const (
	SeriesSourceOptGreeks = "opt_greeks"
	optGreeksTimeFrame    = "1m"
	optGreeksMinuteMS     = int64(60000)

	FieldGreekDelta      = "delta"
	FieldGreekGamma      = "gamma"
	FieldGreekVega       = "vega"
	FieldGreekTheta      = "theta"
	FieldGreekRho        = "rho"
	FieldGreekMarkIV     = "mark_iv"
	FieldGreekBidIV      = "bid_iv"
	FieldGreekAskIV      = "ask_iv"
	FieldGreekMarkPrice  = "mark_price"
	FieldGreekUnderlying = "underlying_price"
)

// NewOptGreeksSeriesInfo is the series of venue greeks. IVs are decimals (0.55 = 55%).
func NewOptGreeksSeriesInfo() *orm.SeriesInfo {
	names := []string{FieldGreekDelta, FieldGreekGamma, FieldGreekVega, FieldGreekTheta, FieldGreekRho,
		FieldGreekMarkIV, FieldGreekBidIV, FieldGreekAskIV, FieldGreekMarkPrice, FieldGreekUnderlying}
	fields := make([]orm.SeriesField, len(names))
	for i, n := range names {
		fields[i] = orm.SeriesField{Name: n, Type: "float"}
	}
	return orm.NewSeriesInfo(SeriesSourceOptGreeks, optGreeksTimeFrame, fields)
}

// OptGreeksRecord converts one snapshot of option sid. A value the venue did not report (0 or NaN for a greek
// that can legitimately be 0 is indistinguishable, so only NaN and Inf are dropped to NULL) keeps its column
// absent.
func OptGreeksRecord(sid int32, g *banexg.OptionGreeks) *orm.DataRecord {
	if g == nil || g.TimeStamp <= 0 {
		return nil
	}
	start := g.TimeStamp - g.TimeStamp%optGreeksMinuteMS
	values := map[string]any{}
	for name, v := range map[string]float64{FieldGreekDelta: g.Delta, FieldGreekGamma: g.Gamma, FieldGreekVega: g.Vega,
		FieldGreekTheta: g.Theta, FieldGreekRho: g.Rho, FieldGreekMarkIV: g.MarkIV, FieldGreekBidIV: g.BidIV,
		FieldGreekAskIV: g.AskIV, FieldGreekMarkPrice: g.MarkPrice, FieldGreekUnderlying: g.Underlying} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			values[name] = nil
			continue
		}
		values[name] = v
	}
	return &orm.DataRecord{Sid: sid, TimeMS: start, EndMS: start + optGreeksMinuteMS, Closed: true, Values: values}
}

// FetchOptGreeksRecords downloads the current greeks of the options from a venue with banexg.GreeksFetcher: one
// row per option the venue answered for (matched by symbol).
func FetchOptGreeksRecords(exchange banexg.BanExchange, options []*orm.Instrument) (map[int32]*orm.DataRecord, *errs.Error) {
	fetcher, err := exgvenue.Require[banexg.GreeksFetcher](exchange)
	if err != nil {
		return nil, err
	}
	bySymbol := make(map[string]*orm.Instrument, len(options))
	symbols := make([]string, 0, len(options))
	for _, ins := range options {
		if ins != nil && ins.ID > 0 && ins.Symbol != "" && bySymbol[ins.Symbol] == nil {
			bySymbol[ins.Symbol] = ins
			symbols = append(symbols, ins.Symbol)
		}
	}
	if len(symbols) == 0 {
		return nil, nil
	}
	sort.Strings(symbols)
	list, err := fetcher.FetchGreeks(symbols, nil)
	if err != nil {
		return nil, err
	}
	out := make(map[int32]*orm.DataRecord, len(list))
	for _, g := range list {
		if g == nil {
			continue
		}
		if ins := bySymbol[g.Symbol]; ins != nil {
			if rec := OptGreeksRecord(ins.ID, g); rec != nil {
				out[ins.ID] = rec
			}
		}
	}
	return out, nil
}

// SyncOptGreeks stores the current greeks of options and returns how many rows were written.
func SyncOptGreeks(ctx context.Context, store *series.SeriesStore, exchange banexg.BanExchange, options []*orm.Instrument) (int, *errs.Error) {
	if store == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "sync option greeks: a series store is required")
	}
	rows, err := FetchOptGreeksRecords(exchange, options)
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	info := NewOptGreeksSeriesInfo()
	if err := store.Ensure(ctx, info); err != nil {
		return 0, err
	}
	written := 0
	for _, ins := range options {
		if ins == nil || rows[ins.ID] == nil {
			continue
		}
		if err := store.WriteBatch(ctx, info, ins, []*orm.DataRecord{rows[ins.ID]}); err != nil {
			return written, err
		}
		delete(rows, ins.ID)
		written++
	}
	return written, nil
}
