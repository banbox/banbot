package data

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Built-in data sources of the daily reference series: "yield_curve", "swap_rate" and "fx_rate". A strategy
// subscribes them like any other series and the normal backfill downloads what is missing:
//
//	yield_curve  target = orm.YieldCurveInstrument; venue = the data venue named by the instrument's Product
//	             with banexg.YieldCurveFetcher (else the first data venue that has the capability)
//	swap_rate    target = a venue instrument; venue = the data venue of its market with banexg.SwapRateFetcher.
//	             The capability publishes current rates only: history accumulates, it cannot be backfilled.
//	fx_rate      target = orm.FXInstrument "BASE/QUOTE"; venue = the first data venue that lists an instrument
//	             BASE/QUOTE (the venue named by Product when it is set), rates are its daily closes
//
// A backfill records the range it asked for as answered, also when the venue has not published the newest day
// yet. The scheduled reference sync (SyncReferenceData) asks for the last days again on every run and fills
// such a day in.
const builtinRefSeriesSourceVersion = "builtin-ref-series-v1"

var refSeriesLivePollInterval = time.Hour

func init() {
	for _, build := range []func() *RefSeriesSource{newYieldCurveSource, newSwapRateSource, newFXRateSource} {
		build := build
		if err := RegisterDataSourceFactory(build().info.Name, func() DataSource { return build() }); err != nil {
			panic(err)
		}
	}
}

// RefSeriesSource is the data source of one reference series.
type RefSeriesSource struct {
	info  *orm.SeriesInfo
	fetch func(s *RefSeriesSource, ins *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, *errs.Error)

	mu   sync.RWMutex
	deps *RuntimeDeps
}

func newYieldCurveSource() *RefSeriesSource {
	return &RefSeriesSource{info: refdata.NewYieldCurveSeriesInfo(), fetch: fetchYieldCurveHistory}
}

func newSwapRateSource() *RefSeriesSource {
	return &RefSeriesSource{info: refdata.NewSwapRateSeriesInfo(), fetch: fetchSwapRateHistory}
}

func newFXRateSource() *RefSeriesSource {
	return &RefSeriesSource{info: refdata.NewFXRateSeriesInfo(), fetch: fetchFXRateHistory}
}

func (s *RefSeriesSource) Info() *orm.SeriesInfo { return s.info }

func (s *RefSeriesSource) Version() string { return builtinRefSeriesSourceVersion }

func (s *RefSeriesSource) BindRuntimeDeps(deps *RuntimeDeps) {
	s.mu.Lock()
	s.deps = deps
	s.mu.Unlock()
}

func (s *RefSeriesSource) runtimeDeps() *RuntimeDeps {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.deps
}

// AllowHistoryDownload is false for an unbound source, with the network disabled and when the configuration
// forbids downloads in back-tests.
func (s *RefSeriesSource) AllowHistoryDownload() bool {
	deps := s.runtimeDeps()
	if deps == nil || (deps.Core != nil && deps.Core.NetDisabled()) {
		return false
	}
	if deps.Config != nil {
		if cfg := deps.Config.View(); cfg != nil && cfg.BTNoKlineDownload {
			return false
		}
	}
	return true
}

func (s *RefSeriesSource) nowMS() int64 {
	if deps := s.runtimeDeps(); deps != nil && deps.Clock != nil && deps.Clock.TimeMS() > 0 {
		return deps.Clock.TimeMS()
	}
	return time.Now().UnixMilli()
}

func (s *RefSeriesSource) FetchHistory(ctx context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error) {
	if startMS >= endMS {
		return nil, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if sub == nil || sub.Ins == nil || sub.Ins.ID <= 0 {
		return nil, fmt.Errorf("%s history requires a subscription instrument", s.info.Name)
	}
	if !s.AllowHistoryDownload() {
		return nil, nil
	}
	rows, err := s.fetch(s, sub.Ins, startMS, endMS)
	if err != nil {
		if exg.IsNotSupported(err) {
			return nil, nil // no venue of this runtime publishes the series: nothing to download
		}
		return nil, err
	}
	out := rows[:0]
	for _, row := range rows {
		if row != nil && row.TimeMS >= startMS && row.TimeMS < endMS {
			out = append(out, row)
		}
	}
	return out, nil
}

// SubscribeLive polls the venue for rows that end after the newest one emitted.
func (s *RefSeriesSource) SubscribeLive(ctx context.Context, subs []*orm.Subscription, sink DataSink) error {
	if len(subs) == 0 || sink == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cloned := make([]*orm.Subscription, 0, len(subs))
	lastEnd := make(map[int32]int64, len(subs))
	nowMS := s.nowMS()
	for _, sub := range subs {
		if sub != nil && sub.Ins != nil {
			cp := *sub
			cloned = append(cloned, &cp)
			lastEnd[sub.Ins.ID] = nowMS
		}
	}
	if len(cloned) == 0 {
		return nil
	}
	const dayMS = int64(86_400_000)
	go func() {
		ticker := time.NewTicker(refSeriesLivePollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				curMS := s.nowMS()
				for _, sub := range cloned {
					if ctx.Err() != nil {
						return
					}
					// rows are daily: one that ends after the newest emitted started at most a day before it
					rows, err := s.FetchHistory(ctx, sub, lastEnd[sub.Ins.ID]-dayMS, curMS)
					if err != nil {
						continue
					}
					var fresh []*orm.DataRecord
					for _, row := range rows {
						if row.EndMS > lastEnd[sub.Ins.ID] && row.EndMS <= curMS {
							fresh = append(fresh, row)
						}
					}
					if len(fresh) > 0 {
						lastEnd[sub.Ins.ID] = fresh[len(fresh)-1].EndMS
						_ = sink.Emit(sub, fresh)
					}
				}
			}
		}
	}()
	return nil
}

// refDataVenues lists the distinct data venues of the runtime, the one with id prefer first.
func refDataVenues(deps *RuntimeDeps, prefer string) []banexg.BanExchange {
	var first, rest []banexg.BanExchange
	for _, venue := range deps.markets().DataVenues() {
		exchange := venue.Exchange()
		if exchange == nil {
			continue
		}
		if prefer != "" && venue.ID == prefer {
			first = append(first, exchange)
		} else {
			rest = append(rest, exchange)
		}
	}
	return append(first, rest...)
}

func notSupported(what string) *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "no data venue of this runtime serves %s", what)
}

func fetchYieldCurveHistory(s *RefSeriesSource, ins *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, *errs.Error) {
	for _, exchange := range refDataVenues(s.runtimeDeps(), ins.Product) {
		if ins.Product != "" && exg.VenueID(exchange) != ins.Product {
			break // the curve names its venue: another venue's curve of the same name is a different curve
		}
		if exg.Supports[banexg.YieldCurveFetcher](exchange) {
			return refdata.FetchYieldCurveRecords(exchange, ins, startMS, endMS)
		}
	}
	return nil, notSupported("yield curve " + ins.Symbol)
}

func fetchSwapRateHistory(s *RefSeriesSource, ins *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, *errs.Error) {
	nowMS := s.nowMS()
	if nowMS < startMS || nowMS >= endMS+int64(86_400_000) {
		return nil, nil // only today's rates exist
	}
	exchange := s.runtimeDeps().For(ins).exchange()
	if exchange == nil {
		return nil, notSupported("swap rates of " + ins.Symbol)
	}
	rows, err := refdata.FetchSwapRateRecords(exchange, []*orm.Instrument{ins}, nowMS)
	if err != nil || rows[ins.ID] == nil {
		return nil, err
	}
	return []*orm.DataRecord{rows[ins.ID]}, nil
}

// refFXVenue finds the venue and its symbol whose daily closes price the pair of ins.
func refFXVenue(venues []banexg.BanExchange, ins *orm.Instrument) (banexg.BanExchange, string) {
	for _, exchange := range venues {
		if ins.Product != "" && exg.VenueID(exchange) != ins.Product {
			continue
		}
		if market, err := exchange.GetMarket(ins.Symbol); err == nil && market != nil && market.Base == ins.Base && market.Quote == ins.Quote {
			return exchange, market.Symbol
		}
	}
	return nil, ""
}

func fetchFXRateHistory(s *RefSeriesSource, ins *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, *errs.Error) {
	exchange, symbol := refFXVenue(refDataVenues(s.runtimeDeps(), ins.Product), ins)
	if exchange == nil {
		return nil, notSupported("fx pair " + ins.Symbol)
	}
	return refdata.FetchFXRateRecords(exchange, symbol, ins, startMS, min(endMS, s.nowMS()))
}
