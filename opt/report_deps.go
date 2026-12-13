package opt

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ReportDeps owns the state needed by report/replay helpers. It is deliberately
// narrower than Runtime: report code binds only the config, market, wallet,
// order, symbol, and storage owners it actually consumes.
type ReportDeps struct {
	Config         *config.Spec
	Core           *core.State
	Clock          *btime.ClockState
	Market         *marketstate.MarketState
	Symbols        *catalog.Catalog
	Storage        *storage.Storage
	Strategies     *strat.State
	Orders         *ormo.OrderState
	Trading        *biz.TradingState
	Markets        *exgmarket.Markets // an instrument is read through the data venue of its market
	Accounts       *rtenv.AccountBook
	DefaultAccount string
}

func NewReportDeps(deps *biz.RuntimeDeps) *ReportDeps {
	return &ReportDeps{
		Config:         deps.Config,
		Core:           deps.Core,
		Clock:          deps.Clock,
		Market:         deps.Market,
		Symbols:        deps.Symbols,
		Storage:        deps.Storage,
		Strategies:     deps.Strategies,
		Orders:         deps.Orders,
		Trading:        deps.Trading,
		Markets:        deps.Markets,
		Accounts:       deps.Accounts,
		DefaultAccount: deps.DefaultAccount,
	}
}

// orderCurrencies returns the quote and settle currencies of the instrument an order trades: the catalog's
// instrument of its sid, else the one the default venue lists as its symbol.
func (d *ReportDeps) orderCurrencies(od *ormo.InOutOrder) (quote, settle string, ok bool) {
	if d == nil || d.Symbols == nil || od == nil {
		return "", "", false
	}
	ins := d.Symbols.BySID(int32(od.Sid))
	if ins == nil || ins.Symbol != od.Symbol {
		ins, _ = d.Symbols.Resolve(od.Symbol)
	}
	if ins == nil {
		return "", "", false
	}
	return ins.Quote, ins.Settle, true
}

func reportDepsFromRuntime(deps *biz.RuntimeDeps) *ReportDeps {
	if deps == nil {
		return nil
	}
	return NewReportDeps(deps)
}

func (d *ReportDeps) validateSeries() *errs.Error {
	if d == nil {
		return errs.NewMsg(core.ErrBadConfig, "report dependencies are required")
	}
	missing := make([]string, 0, 2)
	if d.Symbols == nil {
		missing = append(missing, "symbols")
	}
	if d.Storage == nil {
		missing = append(missing, "storage")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime report requires %s state", strings.Join(missing, " and "))
	}
	// A report's symbol catalog and query owner must be the same concrete
	// binding. An unbound symbol state is not safe merely because a storage
	// owner was supplied: resolving from one catalog and querying another can
	// silently produce a mixed report.
	if d.Symbols.Storage() != d.Storage {
		return errs.NewMsg(core.ErrBadConfig, "runtime report symbols and storage must share an owner")
	}
	return nil
}

func (d *ReportDeps) validateResult() *errs.Error {
	if d == nil {
		return errs.NewMsg(core.ErrBadConfig, "report dependencies are required")
	}
	missing := make([]string, 0, 9)
	if d.Config == nil || d.Config.View() == nil {
		missing = append(missing, "config")
	}
	if d.Trading == nil {
		missing = append(missing, "trading")
	}
	if d.Orders == nil {
		missing = append(missing, "orders")
	}
	if d.Market == nil || d.Market.Prices == nil {
		missing = append(missing, "market prices")
	}
	if d.Symbols == nil {
		missing = append(missing, "symbols")
	}
	if d.Storage == nil {
		missing = append(missing, "storage")
	}
	if d.Accounts == nil {
		missing = append(missing, "accounts")
	}
	if d.DefaultAccount == "" {
		missing = append(missing, "default account")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime report requires %s state", strings.Join(missing, ", "))
	}
	if d.Accounts.Get(d.DefaultAccount) == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime report default account %q is not configured", d.DefaultAccount)
	}
	if d.Symbols.Storage() != d.Storage {
		return errs.NewMsg(core.ErrBadConfig, "runtime report symbols and storage must share an owner")
	}
	return nil
}

func (d *ReportDeps) dateStr(timestamp int64, format string) string {
	if format == "" {
		format = core.DefaultDateFmt
	}
	var location *time.Location
	if d != nil && d.Config != nil {
		location = d.Config.Location()
	} else {
		location = time.UTC
	}
	return btime.MSToTime(timestamp).In(location).Format(format)
}

func (d *ReportDeps) configView() *config.Config {
	if d == nil || d.Config == nil {
		return nil
	}
	return d.Config.View()
}

func (d *ReportDeps) account() string {
	if d.DefaultAccount != "" {
		return d.DefaultAccount
	}
	if d.Config != nil {
		if account := d.Config.DefaultAccount(); account != "" {
			return account
		}
	}
	return "default"
}

func (d *ReportDeps) strictBacktest() bool {
	if d == nil || d.Core == nil {
		return false
	}
	cfg := d.configView()
	return d.Core.IsBacktest() && cfg != nil && cfg.BTStrict
}

// orderedBacktest: every backtest walks maps / open orders in a stable order (config.OrderedBacktest).
func (d *ReportDeps) orderedBacktest() bool {
	return d != nil && d.Core != nil && d.Core.IsBacktest()
}

func (d *ReportDeps) wallet() *acct.VenueBalances {
	if d.Trading != nil {
		return d.Trading.Wallet(d.account())
	}
	return nil
}

func (d *ReportDeps) context() context.Context {
	if d.Core != nil {
		if ctx := d.Core.Context(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

func (d *ReportDeps) logger() *zap.Logger {
	if d == nil || d.Core == nil {
		return log.L()
	}
	return d.Core.Log()
}

// markets returns the runtime's markets: the ones bound to the catalog, else the ones the dependencies carry.
func (d *ReportDeps) markets() *exgmarket.Markets {
	if d == nil {
		return nil
	}
	if d.Symbols != nil && d.Symbols.Markets().Len() > 0 {
		return d.Symbols.Markets()
	}
	return d.Markets
}

// marketOf returns the market that serves an instrument: its own market, else the runtime's only market. nil =
// the runtime has several markets and none lists the instrument.
func (d *ReportDeps) marketOf(ins *orm.Instrument) *exgmarket.MarketCtx {
	if d == nil || d.Symbols == nil || ins == nil {
		return nil
	}
	if d.Symbols.Markets().Len() > 0 {
		return d.Symbols.MarketFor(ins)
	}
	markets := d.markets()
	for _, market := range markets.List() {
		if d.Symbols.InMarket(ins, market) {
			return market
		}
	}
	if markets.Len() == 1 {
		return markets.List()[0]
	}
	return nil
}

// dataExchange returns the data venue of an instrument's market, nil when no market serves it.
func (d *ReportDeps) dataExchange(ins *orm.Instrument) banexg.BanExchange {
	if market := d.marketOf(ins); market != nil {
		return market.DataExchange()
	}
	return nil
}

// orderSid is the instrument id the report aggregates an order under: its sid, else the id of the instrument
// its symbol names in the report's markets (0 when neither is known; such orders share one key).
func (d *ReportDeps) orderSid(od *ormo.InOutOrder) int32 {
	if od == nil {
		return 0
	}
	if od.Sid > 0 {
		return int32(od.Sid)
	}
	if exs, err := d.symbol(od.Symbol); err == nil {
		return exs.ID
	}
	return 0
}

// pairInstrument returns the instrument of an aggregation key: the catalog's instrument of the sid, else the one
// the symbol of its first order names.
func (d *ReportDeps) pairInstrument(sid int32, orders []*ormo.InOutOrder) (*orm.Instrument, *errs.Error) {
	if d.Symbols != nil && sid > 0 {
		if exs := d.Symbols.BySID(sid); exs != nil {
			return exs, nil
		}
	}
	if len(orders) == 0 {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d not found in report symbol state", sid)
	}
	return d.symbol(orders[0].Symbol)
}

// sortedPairSids orders the aggregation keys of per-instrument orders by symbol, then sid: the legacy symbol
// order, with the id as the tie-break between markets listing one symbol.
func sortedPairSids(pairOrders map[int32][]*ormo.InOutOrder) []int32 {
	sids := colls.KeysOfMap(pairOrders)
	symbolOf := func(sid int32) string {
		if orders := pairOrders[sid]; len(orders) > 0 {
			return orders[0].Symbol
		}
		return ""
	}
	slices.SortFunc(sids, func(a, b int32) int {
		if c := cmp.Compare(symbolOf(a), symbolOf(b)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	return sids
}

// symbol resolves a pair of the run in the runtime's markets (label order).
func (d *ReportDeps) symbol(pair string) (*orm.Instrument, *errs.Error) {
	if d.Symbols == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "report symbol state is required")
	}
	if d.Symbols.Markets().Len() == 0 {
		if d.Markets.Len() == 0 {
			return nil, errs.NewMsg(core.ErrBadConfig, "report markets are required")
		}
		for _, market := range d.Markets.List() {
			if exs, err := d.Symbols.ResolveIn(market, pair); err == nil {
				return exs, nil
			}
		}
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not found in report symbol state", pair)
	}
	exs, err := d.Symbols.Resolve(pair)
	if err != nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s not found in report symbol state", pair)
	}
	return exs, nil
}

// queries opens a session that reads ins through the data venue of its market.
func (d *ReportDeps) queries(ins *orm.Instrument) (*storage.Queries, func(), *errs.Error) {
	if d == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "report dependencies are required")
	}
	if d.Storage != nil {
		ctx := d.context()
		queries, conn, err := d.Storage.Conn(ctx)
		// Explicit replay report collection runs after the feeder has finished.
		// Some runtime paths cancel the feeder context before the final report
		// queries execute, even though the storage is still open. Reacquire with
		// a bounded process context so a completed local replay can persist its
		// detail and order evidence instead of failing with DbConnFail/context
		// canceled. The storage itself is still released by the callback below.
		if err != nil && ctx != nil && ctx.Err() != nil {
			queries, conn, err = d.Storage.Conn(context.Background())
		}
		if err != nil {
			return nil, nil, err
		}
		options := storage.NewKlineRuntimeOptions(d.Core, d.configView(), d.reportNowMS(), d.Storage)
		queries = catalog.On(queries).WithSeriesCatalog(d.Symbols).
			WithExchange(d.dataExchange(ins)).
			WithKlineRuntimeOptions(options)
		return queries, func() {
			if conn != nil {
				conn.Release()
			}
		}, nil
	}
	return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime report storage is required")
}

func (d *ReportDeps) reportNowMS() int64 {
	if d != nil && d.Clock != nil {
		return d.Clock.TimeMS()
	}
	return 0
}

func (d *ReportDeps) bizRuntimeDeps() *biz.RuntimeDeps {
	if d == nil {
		return &biz.RuntimeDeps{Env: &rtenv.Env{}}
	}
	return &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: d.Core, Clock: d.Clock, Config: d.Config, Symbols: d.Symbols, Storage: d.Storage, Markets: d.Markets},

		Market: d.Market,

		Strategies: d.Strategies,
		Orders:     d.Orders,
		Trading:    d.Trading,

		Accounts:       d.Accounts,
		DefaultAccount: d.DefaultAccount,
	}
}

// replayQueryEndMS bounds a report's K-line query to the backtest window. Report curves are aligned past the last
// order exit (end-of-run clean up), which must not read market data after the cutoff; the curve itself still spans
// endMS, carrying the last close inside the window forward.
func (d *ReportDeps) replayQueryEndMS(endMS int64) int64 {
	var timeRange *config.TimeTuple
	backtest := d.Core != nil && d.Core.IsBacktest()
	if cfg := d.configView(); cfg != nil {
		timeRange = cfg.TimeRange
	}
	if !backtest || timeRange == nil || timeRange.EndMS <= 0 {
		return endMS
	}
	return min(endMS, timeRange.EndMS)
}
