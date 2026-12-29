package goods

import (
	"strings"

	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
)

func (d *FilterContext) querySeries(exs *orm.Instrument, timeframe string, startMS, endMS int64, limit int) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	if d == nil || d.Symbols == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for historical filter")
	}
	var sess *ormStorage.Queries
	var conn *pgxpool.Conn
	var err *errs.Error
	if d.Storage != nil {
		sess, conn, err = d.Storage.Conn(d.context())
	} else {
		sess, conn, err = d.Symbols.Conn(d.context())
	}
	if err != nil {
		return nil, nil, err
	}
	defer conn.Release()
	sess = catalog.On(sess).WithSeriesCatalog(d.Symbols).WithExchange(d.Exchange).WithKlineRuntimeOptions(
		ormStorage.NewKlineRuntimeOptions(d.Core, d.ConfigView(), runtimeFilterNow(d, endMS), d.Storage))
	return series.On(sess).GetSeries(d.context(), exs, timeframe, startMS, endMS, limit, false)
}

// loadBars hands the last num bars of timeframe tf before endMS of every symbol to handle: FilterContext.LoadBars
// when set, else the stored bars (downloaded first when the runtime allows it).
func (d *FilterContext) loadBars(symbols []string, tf string, num int, endMS int64, handle func(string, []*banexg.Kline)) *errs.Error {
	if d.LoadBars != nil {
		return d.LoadBars(d, symbols, tf, num, endMS, handle)
	}
	storage := d.Storage
	if storage == nil {
		storage = d.Symbols.Storage()
	}
	options := ormStorage.NewKlineRuntimeOptions(d.Core, d.ConfigView(), runtimeFilterNow(d, endMS), storage)
	// the bars are handed out only after the whole download succeeded, so waiting out a venue rate limit and
	// downloading again is safe
	return exacct.StartupRetry.DoVenue(d.context(), "pair filter bars "+tf, func() *errs.Error {
		return download.FastBulkOHLCVWithSymbolStateAndOptions(d.Symbols, d.Exchange, symbols, tf, 0, endMS, num,
			func(symbol, _ string, klines []*banexg.Kline, _ []*orm.AdjInfo) { handle(symbol, klines) }, options)
	})
}

// barValue is the ranking value of one bar. top_by amount / quote use the turnover column the bar family
// stores (crypto `quote`, stock and future `amount`, both read as Kline.Quote); a bar that carries none, and the
// default ranking (""), value the bar as close * volume. top_by volume uses the traded volume.
func barValue(topBy string, k *banexg.Kline) float64 {
	switch topBy {
	case config.TopByVolume:
		return k.Volume
	case config.TopByAmount, config.TopByQuote:
		if k.Quote > 0 {
			return k.Quote
		}
	}
	return k.Close * k.Volume
}

// lookback turns a back_period into the bars to read. Periods are counted in the market's own trading time: Nd
// is the last N trading days (N daily bars), a period below a day is that many bars of the hour/minute
// timeframe. On a market that trades around the clock a week or a month is 7 or 30 days as before; on a market
// with a trading calendar they are ambiguous (5 or 7 trading days?) and rejected: write the days.
func (d *FilterContext) lookback(period string) (string, int, *errs.Error) {
	if period == "" {
		period = "1d"
	}
	secs, err := utils2.TFToSecSafe(period)
	if err != nil || secs <= 0 {
		return "", 0, errs.NewMsg(core.ErrBadConfig, "bad back_period %q, want a number and a unit like 20d or 4h", period)
	}
	if secs >= 7*utils2.SecsDay && !d.aroundTheClock() && !strings.HasSuffix(period, "d") {
		return "", 0, errs.NewMsg(core.ErrBadConfig,
			"back_period %q is ambiguous on market %s, which has a trading calendar: count trading days (e.g. %dd)",
			period, d.marketLabel(), secs/utils2.SecsDay)
	}
	tf, num := calendar.SecsToTfNum(secs)
	return tf, num, nil
}

func runtimeFilterNow(deps *FilterContext, _ int64) int64 {
	if deps != nil && deps.Clock != nil {
		return deps.Clock.TimeMS()
	}
	return 0
}

func filterByOHLCV(deps *FilterContext, symbols []string, timeFrame string, endMS int64, limit int,
	adj int, cb func(string, []*banexg.Kline) bool,
) ([]string, *errs.Error) {
	if deps == nil || deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for historical filter")
	}
	if deps.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for historical filter")
	}
	options := ormStorage.NewKlineRuntimeOptions(deps.Core, deps.ConfigView(), runtimeFilterNow(deps, endMS), deps.Storage)
	var has = make(map[string]struct{})
	handle := func(pair string, _ string, arr []*banexg.Kline, adjs []*orm.AdjInfo) {
		arr = download.ApplyAdj(adjs, arr, adj, endMS, 0)
		if cb(pair, arr) {
			has[pair] = struct{}{}
		}
	}
	if err := download.FastBulkOHLCVWithSymbolStateAndOptions(deps.Symbols, deps.Exchange, symbols, timeFrame,
		0, endMS, limit, handle, options); err != nil {
		return nil, err
	}
	result := make([]string, 0, len(has))
	for _, pair := range symbols {
		if _, ok := has[pair]; ok {
			result = append(result, pair)
		}
	}
	return result, nil
}
