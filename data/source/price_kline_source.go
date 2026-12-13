package source

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/calendar"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"math"
	"strings"
	"sync"
	"time"
)

const (
	builtinMarkKlineSourceVersion    = "builtin-mark-kline-v1"
	builtinIndexKlineSourceVersion   = "builtin-index-kline-v1"
	builtinPremiumKlineSourceVersion = "builtin-premium-kline-v1"

	priceKlineRESTBatchSize = 500
)

var priceKlineLivePollInterval = time.Minute

func init() {
	for _, entry := range []struct {
		name    string
		factory DataSourceFactory
	}{
		{name: orm.SeriesSourceMarkKline, factory: func() DataSource { return NewMarkKlineDataSource(nil) }},
		{name: orm.SeriesSourceIndexKline, factory: func() DataSource { return NewIndexKlineDataSource(nil) }},
		{name: orm.SeriesSourcePremiumKline, factory: func() DataSource { return NewPremiumKlineDataSource(nil) }},
	} {
		if err := RegisterDataSourceFactory(entry.name, entry.factory); err != nil {
			panic(err)
		}
	}
}

// PriceKlineDataSource is the built-in exchange-agnostic multi-timeframe OHLC
// series provider for derivative mark price ("mark_kline"), spot index price
// ("index_kline"), and perpetual basis / premium index ("premium_kline").
// Each closed bar covering [TimeMS, TimeMS+tfMS) exposes float fields
// open/high/low/close (preserving negative basis values and resampling via
// open=first, high=max, low=min, close=last without volume>0 filtering).
type PriceKlineDataSource struct {
	info      *orm.SeriesInfo
	priceType string
	version   string

	mu  sync.RWMutex
	env Env
}

func newPriceKlineDataSource(sourceName, priceType, version string, env Env) *PriceKlineDataSource {
	return &PriceKlineDataSource{
		info:      orm.NewPriceKlineSeriesInfo(sourceName, orm.DefaultPriceKlineTF),
		priceType: priceType,
		version:   version,
		env:       env,
	}
}

func NewMarkKlineDataSource(env Env) *PriceKlineDataSource {
	return newPriceKlineDataSource(orm.SeriesSourceMarkKline, "mark", builtinMarkKlineSourceVersion, env)
}

func NewIndexKlineDataSource(env Env) *PriceKlineDataSource {
	return newPriceKlineDataSource(orm.SeriesSourceIndexKline, "index", builtinIndexKlineSourceVersion, env)
}

func NewPremiumKlineDataSource(env Env) *PriceKlineDataSource {
	return newPriceKlineDataSource(orm.SeriesSourcePremiumKline, "premiumIndex", builtinPremiumKlineSourceVersion, env)
}

func (s *PriceKlineDataSource) Info() *orm.SeriesInfo {
	return s.info
}

func (s *PriceKlineDataSource) Version() string {
	return s.version
}

func (s *PriceKlineDataSource) SeriesInfoForTimeFrame(timeFrame string) (*orm.SeriesInfo, bool) {
	tf := strings.TrimSpace(timeFrame)
	if tf == "" {
		return s.info, true
	}
	if !orm.IsPriceKlineTimeFrame(tf) {
		return nil, false
	}
	return orm.NewPriceKlineSeriesInfo(s.info.Name, tf), true
}

func (s *PriceKlineDataSource) SubTimeFrames(targetTimeFrame string) []string {
	targetSecs, err := utils2.TFToSecSafe(strings.TrimSpace(targetTimeFrame))
	if err != nil || targetSecs <= 0 {
		return nil
	}
	candidates := []string{"1d", "12h", "8h", "6h", "4h", "2h", "1h", "30m", "15m", "5m", "3m", "1m"}
	var out []string
	for _, cand := range candidates {
		candSecs, cErr := utils2.TFToSecSafe(cand)
		if cErr != nil || candSecs <= 0 || candSecs >= targetSecs {
			continue
		}
		if targetSecs%candSecs == 0 {
			out = append(out, cand)
		}
	}
	return out
}

func (s *PriceKlineDataSource) BindEnv(env Env) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.env = env
	s.mu.Unlock()
}

func (s *PriceKlineDataSource) runtimeEnv() Env {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.env
}

func (s *PriceKlineDataSource) AllowHistoryDownload() bool {
	// An unbound source has no runtime to download through.
	return allowHistoryDownload(s.runtimeEnv(), true)
}

// resolveExchange returns the venue the instrument's history is read from: the data venue of its market.
func (s *PriceKlineDataSource) resolveExchange(ins *orm.Instrument) banexg.BanExchange {
	if env := s.runtimeEnv(); env != nil {
		return env.DataVenue(ins)
	}
	return nil
}

func (s *PriceKlineDataSource) resolveTimeFrame(sub *orm.Subscription) (string, int64, error) {
	tf := orm.DefaultPriceKlineTF
	if sub != nil && strings.TrimSpace(sub.TimeFrame) != "" {
		tf = strings.TrimSpace(sub.TimeFrame)
	}
	if !orm.IsPriceKlineTimeFrame(tf) {
		return "", 0, fmt.Errorf("unsupported %s timeframe %q", s.info.Name, tf)
	}
	secs, err := utils2.TFToSecSafe(tf)
	if err != nil || secs <= 0 {
		return "", 0, fmt.Errorf("invalid %s timeframe %q", s.info.Name, tf)
	}
	return tf, int64(secs) * 1000, nil
}

func (s *PriceKlineDataSource) FetchHistory(ctx context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error) {
	return s.fetchHistoryBounded(ctx, sub, startMS, endMS, 0)
}

func (s *PriceKlineDataSource) FetchHistoryPage(ctx context.Context, sub *orm.Subscription, startMS, endMS int64, limit int) ([]*orm.DataRecord, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%s history page limit must be positive", s.info.Name)
	}
	return s.fetchHistoryBounded(ctx, sub, startMS, endMS, limit)
}

// historyFetch is the working state of one bounded history request.
type historyFetch struct {
	s                      *PriceKlineDataSource
	sub                    *orm.Subscription
	exchange               banexg.BanExchange
	symbol, tf             string
	tfMS                   int64
	cal                    *calendar.Calendar
	startMS, endMS         int64
	firstOpen, closedEndMS int64
	limit                  int
	records                []*orm.DataRecord
	lastTimeMS             int64
}

func (s *PriceKlineDataSource) fetchHistoryBounded(ctx context.Context, sub *orm.Subscription, startMS, endMS int64, limit int) ([]*orm.DataRecord, error) {
	if startMS >= endMS {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sub == nil || sub.Ins == nil || sub.Ins.Symbol == "" {
		return nil, fmt.Errorf("%s history requires subscription symbol", s.info.Name)
	}
	tf, tfMS, err := s.resolveTimeFrame(sub)
	if err != nil {
		return nil, err
	}
	if !s.AllowHistoryDownload() {
		return nil, nil
	}
	exchange := s.resolveExchange(sub.Ins)
	if exchange == nil {
		return nil, fmt.Errorf("%s source requires an initialized exchange", s.info.Name)
	}
	if exchange.GetNetDisable() || !s.historyMarketSupported(exchange, sub.Ins.Symbol) {
		return nil, nil
	}
	f := &historyFetch{s: s, sub: sub, exchange: exchange, symbol: sub.Ins.Symbol, tf: tf, tfMS: tfMS,
		startMS: startMS, endMS: endMS, limit: limit, lastTimeMS: math.MinInt64}
	// The bars of the instrument's calendar that are complete inside [startMS, endMS).
	cal := sub.Ins.Calendar()
	f.firstOpen = cal.Bind(tfMS).First(startMS)
	if cal.Bind(tfMS).BarEnd(f.firstOpen) > endMS {
		return nil, nil
	}
	f.closedEndMS = cal.Bind(tfMS).Align(endMS)
	if f.closedEndMS <= f.firstOpen {
		return nil, nil
	}
	f.cal = cal
	curSince := f.firstOpen
	if archiveCutover := priceKlineArchiveCutoverMS(exchange); curSince < archiveCutover {
		var unsupported bool
		if curSince, unsupported, err = f.fetchArchives(ctx, curSince, min(f.closedEndMS, archiveCutover)); err != nil || unsupported {
			return nil, err
		}
	}
	unsupported, err := f.fetchREST(ctx, curSince)
	if err != nil || unsupported {
		return nil, err
	}
	if limit > 0 && len(f.records) > limit {
		f.records = f.records[:limit]
	}
	return f.records, nil
}

// historyMarketSupported is false for markets that have no such price kline history (spot and
// non-derivative markets, premium index of futures/options, non-mark price of options).
func (s *PriceKlineDataSource) historyMarketSupported(exchange banexg.BanExchange, symbol string) bool {
	m, mErr := exchange.GetMarket(symbol)
	if mErr != nil || m == nil {
		return true
	}
	if m.Spot || (!m.Contract && !m.Swap && !m.Linear && !m.Inverse && !m.Option) {
		return false
	}
	if s.priceType == "premiumIndex" && (m.Future || m.Option) {
		return false
	}
	return !(m.Option && s.priceType != "mark")
}

// appendBars keeps closed, finite, in-window bars in strictly increasing time; a repeated time replaces.
func (f *historyFetch) appendBars(bars []*banexg.Kline) {
	for _, bar := range bars {
		if bar == nil || bar.Time < f.startMS || bar.Time >= f.closedEndMS {
			continue
		}
		endBarMS := f.cal.Bind(f.tfMS).BarEnd(bar.Time)
		if endBarMS > f.endMS || bar.Time <= 0 {
			continue
		}
		if !isFiniteOHLC(bar.Open, bar.High, bar.Low, bar.Close) {
			continue
		}
		rec := &orm.DataRecord{
			Sid:    f.sub.Ins.ID,
			TimeMS: bar.Time,
			EndMS:  endBarMS,
			Closed: true,
			Values: map[string]any{
				"open":  bar.Open,
				"high":  bar.High,
				"low":   bar.Low,
				"close": bar.Close,
			},
		}
		if len(f.records) > 0 && bar.Time == f.lastTimeMS {
			f.records[len(f.records)-1] = rec
			continue
		}
		if bar.Time > f.lastTimeMS {
			f.records = append(f.records, rec)
			f.lastTimeMS = bar.Time
		}
	}
}

// fetchArchives reads the archive part of the range [curSince, archStop) and returns where REST should
// continue; unsupported means the exchange has no such data at all (the whole fetch yields nothing).
func (f *historyFetch) fetchArchives(ctx context.Context, curSince, archStop int64) (next int64, unsupported bool, err error) {
	if f.limit <= 0 {
		archBars, avail, archErr := exgvenue.FetchPriceOHLCVArchive(ctx, f.exchange, f.s.priceType, f.symbol, f.tf, curSince, archStop)
		if archErr != nil {
			if archErr.Code == errs.CodeNotSupport {
				return curSince, true, nil
			}
			return curSince, false, archErr
		}
		if avail {
			f.appendBars(archBars)
			curSince = archStop
		}
		return curSince, false, nil
	}
	// Step by monthly archive windows when paged so pre-listing gaps are
	// traversed cheaply without decoding multi-year archives in one page.
	for curSince < archStop && len(f.records) < f.limit {
		if err := ctx.Err(); err != nil {
			return curSince, false, err
		}
		winEnd := min(nextUTCMonthBoundaryMS(curSince), archStop)
		archBars, avail, archErr := exgvenue.FetchPriceOHLCVArchive(ctx, f.exchange, f.s.priceType, f.symbol, f.tf, curSince, winEnd)
		if archErr != nil {
			if archErr.Code == errs.CodeNotSupport {
				return curSince, true, nil
			}
			return curSince, false, archErr
		}
		if !avail {
			// If no archive has been found yet, advance across pre-listing
			// months only when the adapter actually exposes PriceOHLCVArchiveFetcher;
			// otherwise break immediately to REST.
			if !hasPriceArchiveCapability(f.exchange) || len(f.records) > 0 {
				break
			}
			curSince = winEnd
			continue
		}
		f.appendBars(archBars)
		curSince = winEnd
	}
	// If every monthly archive probe returned unavailable on a symbol
	// whose archives are simply unpublished, fall back to REST from firstOpen.
	if len(f.records) == 0 && curSince > f.firstOpen {
		curSince = f.firstOpen
	}
	return curSince, false, nil
}

// fetchREST pages OHLCV from curSince up to the closed end (or until the limit is reached).
func (f *historyFetch) fetchREST(ctx context.Context, curSince int64) (unsupported bool, err error) {
	for curSince < f.closedEndMS && (f.limit <= 0 || len(f.records) < f.limit) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		reqBatch := restBatchSize(f.closedEndMS, curSince, f.tfMS, f.limit, len(f.records))
		if reqBatch <= 0 {
			break
		}
		windowEnd := min(f.closedEndMS, curSince+int64(reqBatch)*f.tfMS) - 1
		bars, fetchErr := f.exchange.FetchOHLCV(f.symbol, f.tf, curSince, reqBatch, map[string]interface{}{
			"price":           f.s.priceType,
			banexg.ParamUntil: windowEnd,
		})
		if fetchErr != nil {
			if fetchErr.Code == errs.CodeNotSupport {
				return true, nil
			}
			return false, fetchErr
		}
		f.appendBars(bars)
		if len(bars) > 0 && bars[len(bars)-1].Time+f.tfMS > curSince {
			curSince = bars[len(bars)-1].Time + f.tfMS
		} else {
			curSince += int64(reqBatch) * f.tfMS
		}
	}
	return false, nil
}

// restBatchSize is the number of bars to request next: the remaining bars capped by the REST batch size
// and, when paged, by what is still missing to the limit. Zero or less means nothing is left.
func restBatchSize(closedEndMS, curSince, tfMS int64, limit, have int) int {
	leftBars := int((closedEndMS - curSince) / tfMS)
	if leftBars <= 0 {
		return 0
	}
	reqBatch := min(priceKlineRESTBatchSize, leftBars)
	if limit > 0 {
		if rem := limit - have; rem > 0 && rem < reqBatch {
			reqBatch = rem
		}
	}
	return reqBatch
}

func hasPriceArchiveCapability(exchange banexg.BanExchange) bool {
	if exchange == nil {
		return false
	}
	if _, ok := exchange.(banexg.PriceOHLCVArchiveFetcher); ok {
		return true
	}
	if wrapper, ok := exchange.(interface{ UnderlyingExchange() banexg.BanExchange }); ok {
		return hasPriceArchiveCapability(wrapper.UnderlyingExchange())
	}
	return false
}

func priceKlineArchiveCutoverMS(exchange banexg.BanExchange) int64 {
	var nowMS int64
	if exchange != nil {
		nowMS = exchange.MilliSeconds()
	}
	if nowMS <= 0 {
		nowMS = time.Now().UTC().UnixMilli()
	}
	cutoff := time.UnixMilli(nowMS - int64(48*time.Hour/time.Millisecond)).UTC()
	return time.Date(cutoff.Year(), cutoff.Month(), cutoff.Day(), 0, 0, 0, 0, time.UTC).UnixMilli()
}

func nextUTCMonthBoundaryMS(ms int64) int64 {
	t := time.UnixMilli(ms).UTC()
	return time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func isFiniteOHLC(open, high, low, closeVal float64) bool {
	for _, v := range []float64{open, high, low, closeVal} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

func (s *PriceKlineDataSource) SubscribeLive(ctx context.Context, subs []*orm.Subscription, sink DataSink) error {
	if len(subs) == 0 || sink == nil {
		return nil
	}
	cloned := make([]*orm.Subscription, 0, len(subs))
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil {
			continue
		}
		cp := *sub
		cloned = append(cloned, &cp)
	}
	if len(cloned) == 0 {
		return nil
	}
	nowMS := time.Now().UTC().UnixMilli()
	if ms := envNowMS(s.runtimeEnv()); ms > 0 {
		nowMS = ms
	}
	lastEndByKey := make(map[string]int64, len(cloned))
	for _, sub := range cloned {
		_, tfMS, err := s.resolveTimeFrame(sub)
		if err != nil || tfMS <= 0 {
			tfMS = 60 * 1000
		}
		lastEndByKey[sub.Key().String()] = nowMS - tfMS
	}
	go func() {
		ticker := time.NewTicker(priceKlineLivePollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case tick := <-ticker.C:
				if !s.AllowHistoryDownload() {
					continue
				}
				curMS := tick.UTC().UnixMilli()
				if ms := envNowMS(s.runtimeEnv()); ms > 0 {
					curMS = ms
				}
				for _, sub := range cloned {
					if ctx.Err() != nil {
						return
					}
					key := sub.Key().String()
					sinceMS := lastEndByKey[key]
					rows, err := s.FetchHistory(ctx, sub, sinceMS, curMS)
					if err != nil || len(rows) == 0 {
						continue
					}
					fresh := make([]*orm.DataRecord, 0, len(rows))
					for _, row := range rows {
						if row != nil && row.EndMS > sinceMS {
							fresh = append(fresh, row)
							if row.EndMS > lastEndByKey[key] {
								lastEndByKey[key] = row.EndMS
							}
						}
					}
					if len(fresh) > 0 {
						_ = sink.Emit(sub, fresh)
					}
				}
			}
		}
	}()
	return nil
}
