package opt

import (
	"bytes"
	"cmp"
	"context"
	_ "embed"
	"encoding/csv"
	"errors"
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/com"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/olekukonko/tablewriter/renderer"
	"github.com/olekukonko/tablewriter/tw"
	"gonum.org/v1/gonum/floats"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/olekukonko/tablewriter"
	"go.uber.org/zap"
)

type BTResult struct {
	MaxOpenOrders         int                    `json:"maxOpenOrders"`
	MinReal               float64                `json:"minReal"`
	MaxReal               float64                `json:"maxReal"`         // Maximum Assets 最大资产
	MaxDrawDownPct        float64                `json:"maxDrawDownPct"`  // Maximum drawdown percentage 最大回撤百分比
	ShowDrawDownPct       float64                `json:"showDrawDownPct"` // Displays the maximum drawdown percentage 显示最大回撤百分比
	MaxDrawDownVal        float64                `json:"maxDrawDownVal"`  // Maximum drawdown percentage 最大回撤金额
	ShowDrawDownVal       float64                `json:"showDrawDownVal"` // Displays the maximum drawdown percentage 显示最大回撤金额
	MaxFundOccup          float64                `json:"maxFundOccup"`
	MaxOccupForPair       float64                `json:"maxOccupForPair"`
	BarNum                int                    `json:"barNum"`
	TimeNum               int                    `json:"timeNum"`
	OrderNum              int                    `json:"orderNum"`
	DelistExits           int                    `json:"delistExits"`        // orders force-closed at the last bar because the symbol's data ended early (exit tag delist)
	GapExits              int                    `json:"gapExits"`           // 051: orders force-closed because of a kline hole (exit tag data_gap)
	GapExitPnlShare       float64                `json:"gapExitPnlShare"`    // 071: sum|profit| of data_gap exits / sum|profit| of all orders
	DelistExitPnlShare    float64                `json:"delistExitPnlShare"` // 071: same for delist exits
	lastTime              int64                  // 上次bar的时间戳
	lastPlotMS            int64                  // 上次资金曲线采样时间
	histOdOff             int                    // 计算已完成订单利润的偏移
	donePftLegal          float64                // 已完成订单利润
	Plots                 *PlotData              `json:"plots"`
	EntLabels             []string               `json:"entLabels"`
	EntDatasets           []*ChartDs             `json:"entDatasets"`
	CreateMS              int64                  `json:"createMS"`
	StartMS               int64                  `json:"startMS"`
	EndMS                 int64                  `json:"endMS"`
	PlotEvery             int                    `json:"plotEvery"`
	TotalInvest           float64                `json:"totalInvest"`
	OutDir                string                 `json:"outDir"`
	PairGrps              []*RowItem             `json:"pairGrps"`
	DateGrps              []*RowItem             `json:"dateGrps"`
	EnterGrps             []*RowItem             `json:"enterGrps"`
	ExitGrps              []*RowItem             `json:"exitGrps"`
	ProfitGrps            []*RowItem             `json:"profitGrps"`
	DrawDowns             []*core.TimeValueRange `json:"drawDowns"`
	TmpDrawDown           *core.TimeValueRange   `json:"-"`
	TotProfit             float64                `json:"totProfit"`
	TotCost               float64                `json:"totCost"`
	TotFee                float64                `json:"totFee"`
	TotProfitPct          float64                `json:"totProfitPct"`
	TfHits                map[string]int         `json:"tfHits"`
	WinRatePct            float64                `json:"winRatePct"`
	FinBalance            float64                `json:"finBalance"`
	FinWithdraw           float64                `json:"finWithdraw"`
	SharpeRatio           float64                `json:"sharpeRatio"`
	SortinoRatio          float64                `json:"sortinoRatio"`
	UlcerIndex            *float64               `json:"ulcerIndex"`
	UlcerPerformanceIndex *float64               `json:"ulcerPerformanceIndex"`
	UlcerSource           string                 `json:"ulcerSource,omitempty"`
	// AnnualDays is the annualisation factor (daily observations per year) of Sharpe / Sortino, AnnualFactor of the
	// calendars of the traded instruments: 365 for 24x7 markets, the trading days per year otherwise.
	AnnualDays float64 `json:"annualDays"`
	// FXUnavailable lists the settlement currencies without an FX rate to the base currency; the money totals
	// (TotProfit, TotFee, TotCost) exclude their orders, so a non-empty list marks the report as incomplete.
	FXUnavailable []string `json:"fxUnavailable,omitempty"`
	// RejectCounts counts the orders the ledger refused, by typed reason code (below_lot, no_short, ...).
	RejectCounts map[string]int       `json:"rejectCounts,omitempty"`
	obsCals      []*calendar.Calendar // calendars of the traded instruments: the Ulcer observation days
	DailyEquity  [][2]float64         `json:"dailyEquity,omitempty"` // 052: [UTC day end ms, equity], every day, never decimated
	ulcerDaily   utils.UlcerAccumulator
	ulcerDay     int64
	ulcerPending float64
	ulcerLastMS  int64
	ulcerTail    bool       // DailyEquity's last row is the provisional open-day row appended by collectUlcer
	stateMu      sync.Mutex // serialises the feed goroutine (logState/applyLiquidation) with Collect (status-dump timer)
	CalcDiff     float64    `json:"calcDiff"`
	Stability    float64    `json:"stability"`
	HitSlTp      int        `json:"hitSlTp"`
	// Liquidation contract (BtFeatureLevel 10): present only when the account was liquidated (wallet BOMB with
	// charge_on_bomb off). Equity is 0 from LiquidatedAtMS to the end of the run window.
	Liquidated       bool   `json:"liquidated,omitempty"`
	LiquidatedAtMS   int64  `json:"liquidated_at_ms,omitempty"`
	LiquidatedSymbol string `json:"liquidated_symbol,omitempty"`
	LiquidatedReason string `json:"liquidated_reason,omitempty"`
	// LiquidatedCause (BtFeatureLevel 12): core.LiquidationMargin (the wallet margin check) or
	// core.LiquidationEquityDepleted (account value <= 0 without a margin call). Level 10 / 11 detail.json has no cause
	// (it can only be a margin liquidation).
	LiquidatedCause string `json:"liquidated_cause,omitempty"`
	// FundShortage records failed margin top-ups and rejected / reduced entries; absent when there were none.
	FundShortage *biz.FundShortage `json:"fundShortage,omitempty"`
	runtimeDeps  *biz.RuntimeDeps
	reportDeps   *ReportDeps
}

// ReportDeps owns the state needed by report/replay helpers. It is deliberately
// narrower than Runtime: report code binds only the config, market, wallet,
// order, symbol, and storage owners it actually consumes.
type ReportDeps struct {
	Config         *config.Snapshot
	Core           *core.State
	Clock          *btime.ClockState
	Market         *com.MarketState
	Symbols        *orm.Catalog
	Storage        *orm.Storage
	Strategies     *strat.State
	Orders         *ormo.OrderState
	Trading        *biz.TradingState
	Markets        *exg.Markets // an instrument is read through the data venue of its market
	Accounts       map[string]*config.AccountConfig
	AccountsMu     *sync.RWMutex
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
		AccountsMu:     deps.AccountsMu,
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
	if d.AccountsMu == nil {
		missing = append(missing, "accounts lock")
	}
	if d.DefaultAccount == "" {
		missing = append(missing, "default account")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime report requires %s state", strings.Join(missing, ", "))
	}
	if d.Accounts[d.DefaultAccount] == nil {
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

func (d *ReportDeps) wallet() *biz.BanWallets {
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
func (d *ReportDeps) markets() *exg.Markets {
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
func (d *ReportDeps) marketOf(ins *orm.Instrument) *exg.MarketCtx {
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
	sids := utils.KeysOfMap(pairOrders)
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
func (d *ReportDeps) queries(ins *orm.Instrument) (*orm.Queries, func(), *errs.Error) {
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
		options := orm.NewKlineRuntimeOptions(d.Core, d.configView(), d.reportNowMS(), d.Storage)
		queries = queries.WithSeriesCatalog(d.Symbols).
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
		AccountsMu:     d.AccountsMu,
		DefaultAccount: d.DefaultAccount,
	}
}

type PlotData struct {
	Labels        []string   `json:"labels"`
	OdNum         []int      `json:"odNum"`
	JobNum        []int      `json:"jobNum"`
	Real          []float64  `json:"real"`
	Available     []float64  `json:"available"`
	Profit        []float64  `json:"profit"`
	UnrealizedPOL []float64  `json:"unrealizedPOL"`
	WithDraw      []float64  `json:"withDraw"`
	More          []*ChartDs `json:"more"`
	tmpOdNum      int
}

type RowPart struct {
	WinCount              int                `json:"winCount"`
	OrderNum              int                `json:"orderNum"`
	ProfitSum             float64            `json:"profitSum"`
	ProfitPctSum          float64            `json:"profitPctSum"`
	CostSum               float64            `json:"costSum"`
	Durations             []int              `json:"-"`
	Orders                []*ormo.InOutOrder `json:"-"`
	Sharpe                float64            `json:"sharpe"` // 夏普比率
	Sortino               float64            `json:"sortino"`
	UlcerIndex            *float64           `json:"ulcerIndex"`
	UlcerPerformanceIndex *float64           `json:"ulcerPerformanceIndex"`
	UlcerSource           string             `json:"ulcerSource,omitempty"`
	// FXUnavailable lists the settlement currencies of the group without an FX rate to the base currency: their
	// orders are not in the money sums (ProfitSum, CostSum) and not in the measures.
	FXUnavailable []string `json:"fxUnavailable,omitempty"`
}

type RowItem struct {
	Title string `json:"title"`
	RowPart
}

type PairPicker func(r *BTResult) []string

var (
	pairPickerRegistry   = make(map[string]PairPicker)
	pairPickerRegistryMu sync.RWMutex

	calcMeasureByOrdersFn func([]*ormo.InOutOrder, *ReportDeps) (float64, float64, *errs.Error)
)

func RegisterPairPicker(name string, picker PairPicker) {
	if name == "" || picker == nil {
		panic("pair picker name and function are required")
	}
	pairPickerRegistryMu.Lock()
	pairPickerRegistry[name] = picker
	pairPickerRegistryMu.Unlock()
}

func GetPairPicker(name string) (PairPicker, bool) {
	pairPickerRegistryMu.RLock()
	picker, ok := pairPickerRegistry[name]
	pairPickerRegistryMu.RUnlock()
	return picker, ok
}

func UnregisterPairPicker(name string) {
	pairPickerRegistryMu.Lock()
	delete(pairPickerRegistry, name)
	pairPickerRegistryMu.Unlock()
}

func SnapshotPairPickers() map[string]PairPicker {
	pairPickerRegistryMu.RLock()
	result := make(map[string]PairPicker, len(pairPickerRegistry))
	for name, picker := range pairPickerRegistry {
		result[name] = picker
	}
	pairPickerRegistryMu.RUnlock()
	return result
}

func NewBTResult() *BTResult {
	res := &BTResult{
		Plots:     &PlotData{},
		PlotEvery: 1,
		CreateMS:  btime.UTCStamp(),
	}
	return res
}

func (r *BTResult) reportRuntimeDeps() *ReportDeps {
	if r == nil {
		return nil
	}
	if r.reportDeps != nil {
		return r.reportDeps
	}
	if deps := reportDepsFromRuntime(r.runtimeDeps); deps != nil {
		return deps
	}
	return &ReportDeps{}
}

func (r *BTResult) logger() *zap.Logger {
	if r == nil {
		return log.L()
	}
	return r.reportRuntimeDeps().logger()
}

func (r *BTResult) dateStr(timestamp int64, format string) string {
	return r.reportRuntimeDeps().dateStr(timestamp, format)
}

func (r *BTResult) runtimeConfig() *config.Config {
	return r.reportRuntimeDeps().configView()
}

func (r *BTResult) runtimeCore() *core.State {
	return r.reportRuntimeDeps().Core
}

func (r *BTResult) dataDir() string {
	if deps := r.reportRuntimeDeps(); deps.Config != nil {
		return deps.Config.DataDir
	}
	return ""
}

func (r *BTResult) strategyDir() string {
	if deps := r.reportRuntimeDeps(); deps.Config != nil {
		return deps.Config.StrategyDir
	}
	return ""
}

func (r *BTResult) strategyState() *strat.State {
	return r.reportRuntimeDeps().Strategies
}

func (r *BTResult) historyOrders() []*ormo.InOutOrder {
	deps := r.reportRuntimeDeps()
	if deps.Orders != nil {
		return deps.Orders.HistoricalOrders()
	}
	return nil
}

func (r *BTResult) reportAccount() string {
	return r.reportRuntimeDeps().account()
}

func (r *BTResult) reportWallet() *biz.BanWallets {
	return r.reportRuntimeDeps().wallet()
}

func (r *BTResult) strategyJobs(account string) map[strat.EnvKey]map[string]*strat.StratJob {
	deps := r.reportRuntimeDeps()
	if deps.Strategies == nil {
		return nil
	}
	return deps.Strategies.JobMapsView(account)
}

func (r *BTResult) orderMatchTfs() map[string]bool {
	deps := r.reportRuntimeDeps()
	if deps.Core != nil {
		return deps.Core.OrderMatchTfsSnapshot()
	}
	return nil
}

// rejectCounts counts the typed rejections by reason code: the strategy state's counters (pre-checks and ledger),
// else the account's order manager when it keeps counters (they include orders that never became history), else the Info[Reject] of the history orders.
func (r *BTResult) rejectCounts(orders []*ormo.InOutOrder) map[string]int {
	res := make(map[string]int)
	deps := r.reportRuntimeDeps()
	// the strategy state counts every refusal the strategy was told about: OpenOrder pre-checks, the ledger's
	// rejections and the hub's drops
	for code, num := range deps.Strategies.RejectCounts() {
		res[code] += num
	}
	if len(res) == 0 && deps.Trading != nil {
		if mgr, ok := deps.Trading.OrderManager(deps.account()).(interface{ RejectCounts() map[string]int }); ok {
			for key, num := range mgr.RejectCounts() { // "symbol code"
				res[key[strings.LastIndexByte(key, ' ')+1:]] += num
			}
		}
	}
	if len(res) == 0 {
		for _, od := range orders {
			if code := od.Reject(); code != "" {
				res[code]++
			}
		}
	}
	if len(res) == 0 {
		return nil
	}
	return res
}

func (r *BTResult) doneProfits(off int) float64 {
	deps := r.reportRuntimeDeps()
	if deps.Market == nil || deps.Market.Prices == nil {
		return 0
	}
	orders := r.historyOrders()
	if off < 0 {
		off = 0
	}
	if off >= len(orders) {
		return 0
	}
	var total float64
	for _, order := range orders[off:] {
		quote, _, ok := deps.orderCurrencies(order)
		if !ok {
			continue
		}
		nowMS := int64(0)
		if deps.Clock != nil {
			nowMS = deps.Clock.TimeMS()
		}
		price := deps.Market.Prices.GetCcyPriceAt(nowMS, quote, "", com.PriceExpireMS)
		if price >= 0 {
			total += price * order.Profit
		}
	}
	return total
}

// printBtResult prints the report and writes the result files. The returned error is the one that matters for the
// caller's exit status: detail.json is the machine-readable result, so failing to write it fails the run.
func (r *BTResult) printBtResult(reset bool) *errs.Error {
	if cfg := r.runtimeConfig(); cfg != nil && cfg.StratPerf != nil && cfg.StratPerf.Enable {
		if state := r.runtimeCore(); state != nil {
			state.DumpPerfs(r.OutDir)
		}
	}
	orders := r.historyOrders()
	r.logger().Info("BackTest Reports:\n" + r.cmdReports(orders))
	if short := r.FundShortage; short != nil {
		r.logger().Warn("insufficient wallet balance during backtest, see `fundShortage` in detail.json",
			zap.Int("entryRejects", short.EntryRejects), zap.Int("entryReduced", short.EntryReduced))
	}
	if r.HitSlTp > 0 {
		r.logger().Warn("Stop-loss & take-profit triggered in one K-line — set proper `run_policy[i].refine_tf`",
			zap.Int("bad", r.HitSlTp), zap.Int("total", r.OrderNum))
	}
	r.logger().Info("Saved", zap.String("at", r.OutDir))
	// Intermediate snapshots exclude open-position margin from available cash.
	// Reconcile the final balance only after the backtest has closed positions.
	if reset && r.CalcDiff > 0.01 {
		r.logger().Error("TotInvestment + TotProfit != FinalBalance, may be bug, please report on github",
			zap.Float64("total_invest", r.TotalInvest), zap.Float64("total_profit", r.TotProfit),
			zap.Float64("final_balance", r.FinBalance), zap.Float64("final_withdraw", r.FinWithdraw),
			zap.Float64("calc_diff", r.CalcDiff))
	}
	return r.dumpBtFiles(reset)
}

func (r *BTResult) cmdReports(orders []*ormo.InOutOrder) string {
	var b strings.Builder
	var tblText string
	if len(orders) > 0 {
		items := []struct {
			Title  string
			Handle func(*BTResult) string
		}{
			{Title: " Pair Profits ", Handle: textGroupPairs},
			{Title: " Date Profits ", Handle: textGroupDays},
			{Title: " Profit Ranges ", Handle: textGroupProfitRanges},
			{Title: " Enter Tag ", Handle: textGroupEntTags},
			{Title: " Exit Tag ", Handle: textGroupExitTags},
			{Title: " Drawdowns Top 10 ", Handle: textDrawdowns},
		}
		for _, item := range items {
			tblText = item.Handle(r)
			if tblText != "" {
				width := strings.Index(tblText, "\n")
				head := utils.PadCenter(item.Title, width, "=")
				b.WriteString(head)
				b.WriteString("\n")
				b.WriteString(tblText)
				b.WriteString("\n")
			}
		}
	} else {
		b.WriteString("No Orders Found\n")
	}
	b.WriteString(r.textMetrics(orders))
	return b.String()
}

func (r *BTResult) dumpBtFiles(reset bool) *errs.Error {
	csvPath := fmt.Sprintf("%s/orders.csv", r.OutDir)
	orders := r.historyOrders()
	err_ := dumpOrdersCSV(orders, csvPath, r.reportRuntimeDeps())
	if err_ != nil {
		r.logger().Error("dump orders.csv fail", zap.Error(err_))
	}

	err := ormo.DumpOrdersGobItems(filepath.Join(r.OutDir, "orders.gob"), orders)
	if err != nil {
		r.logger().Warn("dump orders.gob fail", zap.Error(err))
	}

	r.dumpConfig()

	if reset {
		r.dumpStrategy()
	}

	r.dumpStratOutputs(reset)

	r.DumpCharts()

	return r.dumpDetail("")
}

// Collect fills the report metrics from the current state. It may run on the status-dump timer goroutine while the
// backtest still feeds bars, so it holds stateMu like logState.
func (r *BTResult) Collect() *errs.Error {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	return r.collect()
}

func (r *BTResult) collect() *errs.Error {
	orders := r.historyOrders()
	r.OrderNum = len(orders)
	if wallet := r.reportWallet(); wallet != nil {
		r.FundShortage = wallet.FundShortage()
	}
	sumProfit := float64(0)
	sumFee := float64(0)
	sumCost := float64(0)
	winCount := float64(0)
	tfHits := make(map[string]int)
	hitSlTp := 0
	gapExits, delistExits := 0, 0
	absAll, absGap, absDelist := 0.0, 0.0, 0.0
	rdeps := r.reportRuntimeDeps()
	conv := rdeps.baseConv(orders)
	var fxMissing []string
	for _, od := range orders {
		// money totals are base currency amounts; an order without an FX rate is flagged, not counted as 0
		rate, rateOK := orderBaseRate(conv, od)
		if !rateOK {
			fxMissing = addMissing(fxMissing, od.Currency())
			rate = 0
		}
		pft := od.Profit * rate
		absAll += math.Abs(pft)
		if od.ExitTag == "delist" { // biz.ExitTagDelist
			delistExits++
			absDelist += math.Abs(pft)
		}
		sumProfit += pft
		if od.ExitTag == "data_gap" { // biz.ExitTagDataGap
			gapExits++
			absGap += math.Abs(pft)
		}
		sumFee += od.Enter.FeeQuote * rate
		if od.Exit != nil {
			sumFee += od.Exit.FeeQuote * rate
		}
		sumCost += od.EnterCost() / od.Leverage * rate
		if od.Profit > 0 {
			winCount += 1
		}
		oldNum, _ := tfHits[od.Timeframe]
		tfHits[od.Timeframe] = oldNum + 1
		if od.GetInfoString(ormo.OdInfoSLTP) == "yes" {
			hitSlTp += 1
		}
	}
	for tf := range r.orderMatchTfs() {
		if _, ok := tfHits[tf]; !ok {
			tfHits[tf] = 0
		}
	}
	r.HitSlTp = hitSlTp
	r.GapExits = gapExits
	r.DelistExits = delistExits
	if absAll > 0 {
		r.GapExitPnlShare = absGap / absAll
		r.DelistExitPnlShare = absDelist / absAll
	}
	r.TfHits = tfHits
	r.FXUnavailable = fxMissing
	r.obsCals = rdeps.orderCalendars(orders)
	r.AnnualDays = AnnualFactor(r.EndMS, r.obsCals...)
	r.RejectCounts = r.rejectCounts(orders)
	r.TotProfit = sumProfit
	r.TotCost = utils.NanInfTo(sumCost, 0)
	r.TotFee = sumFee
	r.TotProfitPct = r.TotProfit * 100 / r.TotalInvest
	if r.Liquidated {
		// equity is 0 after the liquidation: the whole investment is lost
		r.TotProfit = -r.TotalInvest
		r.TotProfitPct = -100
	}
	if r.MinReal > r.MaxReal {
		r.MinReal = r.MaxReal
	}
	sort.Slice(r.DrawDowns, func(i, j int) bool {
		return r.DrawDowns[i].ValueChg < r.DrawDowns[j].ValueChg
	})
	if len(r.DrawDowns) > 10 {
		r.DrawDowns = r.DrawDowns[:10]
	}
	// Calculate the maximum drawdown on the chart
	// 计算图表上的最大回撤
	ddRate, ddVal := utils.CalcDrawDown(r.Plots.Real, 0)
	r.ShowDrawDownPct = ddRate * 100
	r.ShowDrawDownVal = ddVal
	if len(orders) > 0 {
		r.WinRatePct = winCount * 100 / float64(len(orders))
		if err := r.groupByPairs(orders); err != nil {
			return err
		}
		r.groupByDates(orders)
		r.groupByProfits(orders)
		if err := r.groupByEnters(orders); err != nil {
			return err
		}
		if err := r.groupByExits(orders); err != nil {
			return err
		}
		labels, dsList := calcGroupEndProfitsWithDeps(orders, func(o *ormo.InOutOrder) string {
			return fmt.Sprintf("%v:%v", o.Strategy, o.EnterTag)
		}, ShowNum, r.reportRuntimeDeps())
		r.EntLabels = labels
		r.EntDatasets = dsList
	}
	wallets := r.reportWallet()
	if wallets != nil {
		r.FinWithdraw = wallets.GetWithdrawLegal(nil)
		r.FinBalance = wallets.AvaLegal(nil) + r.FinWithdraw
		if r.Liquidated {
			r.FinBalance = 0
		}
	}
	rangeSecs := (r.EndMS - r.StartMS) / 1000
	sharpe, sortino, err := CalcMeasuresByReal(r.Plots.Real, rangeSecs, "1d", factorPeriods(r.AnnualDays), 0)
	if err != nil {
		return err
	} else {
		r.SharpeRatio, r.SortinoRatio = sharpe, sortino
	}
	r.collectUlcer()
	r.CalcDiff = math.Abs((r.FinBalance-r.TotProfit)/r.TotalInvest - 1)
	r.Stability = utils.CalcAssetStabilityScore(r.Plots.Real, 0)
	return nil
}

func (r *BTResult) textMetrics(orders []*ormo.InOutOrder) string {

	totProfitPct := strconv.FormatFloat(r.TotProfitPct, 'f', 1, 64)
	avfProfit := strconv.FormatFloat(r.TotProfitPct*100/float64(len(orders)), 'f', 2, 64)
	avgCost := r.TotCost / float64(len(orders))
	slices.SortFunc(orders, func(a, b *ormo.InOutOrder) int {
		if order := cmp.Compare(a.Profit, b.Profit); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	drawDownRate := strconv.FormatFloat(r.ShowDrawDownPct, 'f', 2, 64) + "%"
	realDrawDown := strconv.FormatFloat(r.MaxDrawDownPct, 'f', 2, 64) + "%"
	drawDownVal := strconv.FormatFloat(r.ShowDrawDownVal, 'f', 0, 64)
	realDrawVal := strconv.FormatFloat(r.MaxDrawDownVal, 'f', 0, 64)
	sharpeStr := strconv.FormatFloat(r.SharpeRatio, 'f', 2, 64)
	sortinoStr := strconv.FormatFloat(r.SortinoRatio, 'f', 2, 64)
	rows := [][]string{
		{"Backtest From", r.dateStr(r.StartMS, "")},
		{"Backtest To", r.dateStr(r.EndMS, "")},
		{"Max Open Orders", strconv.Itoa(r.MaxOpenOrders)},
		{"Total Orders/BarNum", fmt.Sprintf("%v/%v", len(orders), r.BarNum)},
		{"Total Investment", strconv.FormatFloat(r.TotalInvest, 'f', 0, 64)},
		{"Final Balance", strconv.FormatFloat(r.FinBalance, 'f', 2, 64)},
		{"Final WithDraw", strconv.FormatFloat(r.FinWithdraw, 'f', 2, 64)},
		{"Absolute Profit", strconv.FormatFloat(r.TotProfit, 'f', 2, 64)},
		{"Total Profit %", totProfitPct + "%"},
		{"Total Fee", strconv.FormatFloat(r.TotFee, 'f', 2, 64)},
		{"Avg Profit %%", avfProfit + "%%"},
		{"Total Cost", strconv.FormatFloat(r.TotCost, 'f', 2, 64)},
		{"Avg Cost", strconv.FormatFloat(avgCost, 'f', 2, 64)},
	}
	rows2 := [][]string{
		{"Max Assets", strconv.FormatFloat(r.MaxReal, 'f', 1, 64)},
		{"Min Assets", strconv.FormatFloat(r.MinReal, 'f', 1, 64)},
		{"Max DrawDown", fmt.Sprintf("%v / %v", drawDownRate, realDrawDown)},
		{"Max DrawDown", fmt.Sprintf("%v / %v", drawDownVal, realDrawVal)},
		{"Max Fund Occupy", strconv.FormatFloat(r.MaxFundOccup, 'f', 0, 64)},
		{"Max Occupy by Pair", strconv.FormatFloat(r.MaxOccupForPair, 'f', 0, 64)},
		{"TimeFrames", sortTfMap(r.TfHits)},
		{"Win Rate", strconv.FormatFloat(r.WinRatePct, 'f', 1, 64) + "%"},
		{"Sharpe/Sortino", sharpeStr + " / " + sortinoStr},
		{"Ulcer Index / UPI", formatUlcer(r.UlcerIndex, true) + " / " + formatUlcer(r.UlcerPerformanceIndex, false)},
	}
	if short := r.FundShortage; short != nil {
		rows2 = append(rows2, []string{"Fund Shortage (rej/cut)", fmt.Sprintf("%d / %d",
			short.EntryRejects, short.EntryReduced)})
	}
	if r.Liquidated {
		rows2 = append(rows2, []string{"Liquidated", fmt.Sprintf("%s at %s", r.LiquidatedSymbol, r.dateStr(r.LiquidatedAtMS, ""))})
	}
	if r.AnnualDays != 0 && r.AnnualDays != calendar.AnnualWindowDays {
		rows2 = append(rows2, []string{"Trading Days / Year", strconv.FormatFloat(r.AnnualDays, 'f', 1, 64)})
	}
	if len(r.FXUnavailable) > 0 {
		rows2 = append(rows2, []string{"FX Unavailable (excluded)", strings.Join(r.FXUnavailable, ",")})
	}
	if len(r.RejectCounts) > 0 {
		codes := utils.KeysOfMap(r.RejectCounts)
		slices.Sort(codes)
		parts := make([]string, 0, len(codes))
		for _, code := range codes {
			parts = append(parts, fmt.Sprintf("%s=%d", code, r.RejectCounts[code]))
		}
		rows2 = append(rows2, []string{"Rejections", strings.Join(parts, " ")})
	}
	if len(orders) > 0 {
		worstVal := strconv.FormatFloat(orders[0].Profit, 'f', 1, 64)
		worstPct := strconv.FormatFloat(orders[0].ProfitRate*100, 'f', 1, 64)
		bestVal := strconv.FormatFloat(orders[len(orders)-1].Profit, 'f', 1, 64)
		bestPct := strconv.FormatFloat(orders[len(orders)-1].ProfitRate*100, 'f', 1, 64)
		rows = append(rows, []string{"Best Order", bestVal + "  " + bestPct + "%"})
		rows = append(rows, []string{"Worst Order", worstVal + "  " + worstPct + "%"})
	}
	rows = append(rows, rows2...)
	return renderTable([]string{"Metric", "Value"}, rows, tw.AlignRight)
}

func renderTable(heads []string, rows [][]string, align tw.Align) string {
	var b bytes.Buffer
	cfg := tw.Rendition{
		Borders: tw.Border{Left: tw.On, Top: tw.Off, Right: tw.On, Bottom: tw.Off},
	}
	table := tablewriter.NewTable(&b,
		tablewriter.WithRenderer(renderer.NewMarkdown(cfg)),
		tablewriter.WithConfig(tablewriter.Config{
			Header: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: align},
			},
			Row: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: align},
			},
			Footer: tw.CellConfig{
				Alignment: tw.CellAlignment{Global: align},
			},
		}),
	)
	table.Header(heads)
	table.Bulk(rows)
	table.Render()
	return b.String()
}

func (r *BTResult) groupByPairs(orders []*ormo.InOutOrder) *errs.Error {
	groups, err := groupItemsWithDeps(orders, true, func(od *ormo.InOutOrder, i int) string {
		return od.Symbol
	}, r.reportRuntimeDeps())
	if err != nil {
		return err
	}
	sort.Slice(groups, func(i, j int) bool {
		if groups[i].Sharpe != groups[j].Sharpe {
			return groups[i].Sharpe > groups[j].Sharpe
		}
		return groups[i].Title < groups[j].Title
	})
	r.PairGrps = groups
	return nil
}

func textGroupPairs(r *BTResult) string {
	return printGroups(r.PairGrps, "Pair", true, nil, nil)
}

func (r *BTResult) groupByEnters(orders []*ormo.InOutOrder) *errs.Error {
	groups, err := groupItemsWithDeps(orders, true, func(od *ormo.InOutOrder, i int) string {
		return fmt.Sprintf("%s:%s", od.Strategy, od.EnterTag)
	}, r.reportRuntimeDeps())
	if err != nil {
		return err
	}
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Title < groups[j].Title
	})
	r.EnterGrps = groups
	return nil
}

func textGroupEntTags(r *BTResult) string {
	return printGroups(r.EnterGrps, "Enter Tag", true, nil, nil)
}

func (r *BTResult) groupByExits(orders []*ormo.InOutOrder) *errs.Error {
	groups, err := groupItemsWithDeps(orders, true, func(od *ormo.InOutOrder, i int) string {
		return fmt.Sprintf("%s:%s", od.Strategy, od.ExitTag)
	}, r.reportRuntimeDeps())
	if err != nil {
		return err
	}
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Title < groups[j].Title
	})
	r.ExitGrps = groups
	return nil
}

func textGroupExitTags(r *BTResult) string {
	return printGroups(r.ExitGrps, "Exit Tag", true, nil, nil)
}

func textDrawdowns(r *BTResult) string {
	if len(r.DrawDowns) == 0 {
		return ""
	}
	heads := []string{"Start Time", "Start Value", "Lowest Time", "Lowest Value", "Drawdown Value"}
	var rows [][]string
	for _, dd := range r.DrawDowns {
		if dd.ValueChg >= 0 {
			continue
		}
		startTime := r.dateStr(dd.StartMS, core.DefaultDateFmt)
		startVal := strconv.FormatFloat(dd.StartValue, 'f', 2, 64)
		stopTime := r.dateStr(dd.StopMS, core.DefaultDateFmt)
		stopVal := strconv.FormatFloat(dd.StopValue, 'f', 2, 64)
		ddVal := strconv.FormatFloat(dd.ValueChg, 'f', 2, 64)
		rows = append(rows, []string{startTime, startVal, stopTime, stopVal, ddVal})
	}
	if len(rows) == 0 {
		return ""
	}
	return renderTable(heads, rows, tw.AlignCenter)
}

func (r *BTResult) groupByProfits(orders []*ormo.InOutOrder) {
	odNum := len(orders)
	if odNum == 0 {
		return
	}
	rates := make([]float64, 0, len(orders))
	for _, od := range orders {
		rates = append(rates, od.ProfitRate)
	}
	var clsNum int
	if odNum > 150 {
		clsNum = min(19, int(math.Round(math.Pow(float64(odNum), 0.5))))
	} else {
		clsNum = int(math.Round(math.Pow(float64(odNum), 0.6)))
	}
	res := utils.KMeansVals(rates, clsNum)
	var grpTitles = make([]string, 0, len(res.Clusters))
	for _, gp := range res.Clusters {
		if len(gp.Items) == 0 {
			// KMeansVals can emit empty clusters for degenerate (many-duplicate) inputs.
			// No order maps to an empty cluster (res.RowGIds never references it), but a
			// title slot must still exist so grpTitles stays index-aligned with the cluster
			// ids used below via grpTitles[res.RowGIds[i]].
			grpTitles = append(grpTitles, "")
			continue
		}
		minPct := strconv.FormatFloat(slices.Min(gp.Items)*100, 'f', 2, 64)
		maxPct := strconv.FormatFloat(slices.Max(gp.Items)*100, 'f', 2, 64)
		grpTitles = append(grpTitles, fmt.Sprintf("%s ~ %s%%", minPct, maxPct))
	}
	groups, _ := groupItemsWithDeps(orders, false, func(od *ormo.InOutOrder, i int) string {
		return grpTitles[res.RowGIds[i]]
	}, r.reportRuntimeDeps())
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Orders[0].ProfitRate < groups[j].Orders[0].ProfitRate
	})
	r.ProfitGrps = groups
}

func textGroupProfitRanges(r *BTResult) string {
	return printGroups(r.ProfitGrps, "Profit Range", false, []string{"Enter Tags", "Exit Tags"}, makeEnterExits)
}

func (r *BTResult) groupByDates(orders []*ormo.InOutOrder) {
	units := []string{"1Y", "1Q", "1M", "1w", "1d", "6h", "1h"}
	startMS, endMS := orders[0].RealEnterMS(), orders[len(orders)-1].RealEnterMS()
	var bestTF string
	var bestTFSecs int
	var bestScore float64
	// Find the optimal granularity for grouping
	// 查找分组的最佳粒度
	for _, tf := range units {
		tfSecs := utils2.TFToSecs(tf)
		grpNum := float64(endMS-startMS) / 1000 / float64(tfSecs)
		numPerGp := float64(len(orders)) / grpNum
		score1 := utils.NearScore(grpNum, 18, 2)
		score2 := utils.NearScore(min(numPerGp, 60), 40, 1)
		curScore := score2 * score1
		if curScore > bestScore {
			bestTF = tf
			bestTFSecs = tfSecs
			bestScore = curScore
		}
	}
	if bestTF == "" {
		bestTF = "1d"
		bestTFSecs = utils2.TFToSecs(bestTF)
	}
	tfUnit := bestTF[1]
	groups, _ := groupItemsWithDeps(orders, false, func(od *ormo.InOutOrder, i int) string {
		entMS := od.RealEnterMS()
		if tfUnit == 'Y' {
			return r.dateStr(entMS, "2006")
		} else if tfUnit == 'Q' {
			enterMS := utils2.AlignTfMSecs(entMS, int64(bestTFSecs*1000))
			return r.dateStr(enterMS, "2006-01")
		} else if tfUnit == 'M' {
			return r.dateStr(entMS, "2006-01")
		} else if tfUnit == 'd' && bestTFSecs == utils2.TFToSecs("1d") {
			// the trading day of the order's instrument, not the UTC day
			date := ormo.TradingDate(r.reportRuntimeDeps().instrumentOf(od).Calendar(), entMS, false)
			return fmt.Sprintf("%04d-%02d-%02d", date/10000, date/100%100, date%100)
		} else if tfUnit == 'd' || tfUnit == 'w' {
			enterMS := utils2.AlignTfMSecs(entMS, int64(bestTFSecs*1000))
			return r.dateStr(enterMS, "2006-01-02")
		} else {
			return r.dateStr(entMS, "2006-01-02 15")
		}
	}, r.reportRuntimeDeps())
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Title < groups[j].Title
	})
	r.DateGrps = groups
}

func textGroupDays(r *BTResult) string {
	return printGroups(r.DateGrps, "Date", false, []string{"Enter Tags", "Exit Tags"}, makeEnterExits)
}

func makeEnterExits(orders []*ormo.InOutOrder) []string {
	enters := make(map[string]int)
	exits := make(map[string]int)
	for _, od := range orders {
		if num, ok := enters[od.EnterTag]; ok {
			enters[od.EnterTag] = num + 1
		} else {
			enters[od.EnterTag] = 1
		}
		if num, ok := exits[od.ExitTag]; ok {
			exits[od.ExitTag] = num + 1
		} else {
			exits[od.ExitTag] = 1
		}
	}
	entList := make([]string, 0, len(enters))
	exitList := make([]string, 0, len(enters))
	for k, v := range enters {
		entList = append(entList, fmt.Sprintf("%s/%v", k, v))
	}
	for k, v := range exits {
		exitList = append(exitList, fmt.Sprintf("%s/%v", k, v))
	}
	return []string{
		strings.Join(entList, " "),
		strings.Join(exitList, " "),
	}
}

// groupItemsWithDeps calculates report groups from one report dependency owner.
func groupItemsWithDeps(orders []*ormo.InOutOrder, measure bool, getTag func(od *ormo.InOutOrder, i int) string, deps *ReportDeps) ([]*RowItem, *errs.Error) {
	if len(orders) == 0 {
		return nil, nil
	}
	groups := make(map[string]*RowItem)
	conv := deps.baseConv(orders)
	fxMissing := make(map[string][]string)
	for i, od := range orders {
		tag := getTag(od, i)
		sta, ok := groups[tag]
		// money sums are in the base currency; an order without an FX rate is flagged on its group, not counted as 0
		pft, cost := od.Profit, od.EnterCost()/od.Leverage
		if rate, rateOK := orderBaseRate(conv, od); !rateOK {
			pft, cost = 0, 0
			fxMissing[tag] = addMissing(fxMissing[tag], od.Currency())
		} else if rate != 1 {
			pft, cost = pft*rate, cost*rate
		}
		duration := max(0, int((od.RealExitMS()-od.RealEnterMS())/1000))
		isWin := od.Profit >= 0
		if !ok {
			sta = &RowItem{
				Title: tag,
				RowPart: RowPart{
					OrderNum:     1,
					ProfitSum:    pft,
					ProfitPctSum: od.ProfitRate,
					CostSum:      cost,
					Durations:    []int{duration},
					Orders:       make([]*ormo.InOutOrder, 0, 8),
				},
			}
			sta.Orders = append(sta.Orders, od)
			if isWin {
				sta.WinCount = 1
			}
			groups[tag] = sta
		} else {
			if isWin {
				sta.WinCount += 1
			}
			sta.OrderNum += 1
			sta.ProfitSum += pft
			sta.ProfitPctSum += od.ProfitRate
			sta.CostSum += cost
			sta.Durations = append(sta.Durations, duration)
			sta.Orders = append(sta.Orders, od)
		}
	}
	for tag, cur := range fxMissing {
		groups[tag].FXUnavailable = cur
	}
	if measure {
		// 分30份采样计算指标，太大的话会导致指标偏小
		for _, gp := range groups {
			oc, curveErr := orderEquityCurve(gp.Orders, deps)
			var curve []float64
			var stake, years, factor float64
			if oc != nil {
				curve, stake, years, factor = oc.Curve, oc.Stake, oc.Years, oc.Factor
				gp.FXUnavailable = addMissing(gp.FXUnavailable, oc.FXMissing...)
			}
			var sharpe, sortino float64
			var err *errs.Error
			if calcMeasureByOrdersFn != nil {
				sharpe, sortino, err = calcMeasureByOrdersFn(gp.Orders, deps)
			} else if curveErr != nil {
				err = curveErr
			} else {
				sharpe, sortino, err = measuresByOrderCurve(curve, factor)
			}
			if err != nil {
				return nil, err
			}
			if !math.IsNaN(sharpe) && !math.IsInf(sharpe, 0) {
				gp.Sharpe = sharpe
			}
			if !math.IsNaN(sortino) && !math.IsInf(sortino, 0) {
				gp.Sortino = sortino
			}
			if curveErr == nil && len(curve) > 0 {
				gp.UlcerIndex, gp.UlcerPerformanceIndex, _ = utils.CalcUlcerPerformance(append([]float64{stake}, curve...), years, 0)
				gp.UlcerSource = "daily_order_equity"
			}
		}
	}
	return utils.ValsOfMap(groups), nil
}

func printGroups(groups []*RowItem, title string, measure bool, extHeads []string, prcGrp func([]*ormo.InOutOrder) []string) string {
	heads := []string{title, "Count", "Avg Profit %", "Tot Profit %", "Sum Profit", "Duration(h'm)", "Win Rate"}
	if measure {
		heads = append(heads, "Sharpe/Sortino", "Ulcer Index / UPI (daily order equity)")
	}
	if len(extHeads) > 0 {
		heads = append(heads, extHeads...)
	}
	var rows [][]string
	for _, sta := range groups {
		grpCount := len(sta.Orders)
		numText := strconv.Itoa(grpCount)
		avgProfit := strconv.FormatFloat(sta.ProfitPctSum*100/float64(grpCount), 'f', 2, 64)
		totProfit := strconv.FormatFloat(sta.ProfitSum*100/sta.CostSum, 'f', 2, 64)
		sumProfit := strconv.FormatFloat(sta.ProfitSum, 'f', 2, 64)
		duraText := kMeansDurations(sta.Durations, 3)
		winRate := strconv.FormatFloat(float64(sta.WinCount)*100/float64(grpCount), 'f', 1, 64) + "%"
		row := []string{sta.Title, numText, avgProfit, totProfit, sumProfit, duraText, winRate}
		if measure {
			sharpeStr := strconv.FormatFloat(sta.Sharpe, 'f', 2, 64)
			sortinoStr := strconv.FormatFloat(sta.Sortino, 'f', 2, 64)
			row = append(row, sharpeStr+" / "+sortinoStr)
			row = append(row, formatUlcer(sta.UlcerIndex, true)+" / "+formatUlcer(sta.UlcerPerformanceIndex, false))
		}
		if prcGrp != nil {
			cols := prcGrp(sta.Orders)
			row = append(row, cols...)
		}
		rows = append(rows, row)
	}
	return renderTable(heads, rows, tw.AlignCenter)
}

// CalcMeasureByOrdersWithRuntimeDeps calculates order metrics using only the
// supplied runtime's wallet prices, symbol catalog, and storage owner.
func CalcMeasureByOrdersWithRuntimeDeps(ods []*ormo.InOutOrder, deps *biz.RuntimeDeps) (float64, float64, *errs.Error) {
	return calcMeasureByOrders(ods, NewReportDeps(deps))
}

func calcMeasureByOrders(ods []*ormo.InOutOrder, deps *ReportDeps) (float64, float64, *errs.Error) {
	curve, err := orderEquityCurve(ods, deps)
	if err != nil {
		return 0, 0, err
	}
	if curve == nil {
		return 0, 0, nil
	}
	return measuresByOrderCurve(curve.Curve, curve.Factor)
}

// measuresByOrderCurve annualises the Sharpe / Sortino of a daily curve with factor observations per year.
func measuresByOrderCurve(cumRets []float64, factor float64) (float64, float64, *errs.Error) {
	if len(cumRets) == 0 {
		return 0, 0, nil
	}
	lastRet := cumRets[0]
	retRates := make([]float64, len(cumRets))
	for i, ret := range cumRets {
		retRates[i] = (ret - lastRet) / lastRet
		lastRet = ret
	}
	return calcMeasures(retRates, factorPeriods(factor), 0)
}

// orderCurve is the daily order equity of a group of orders in the account base currency.
type orderCurve struct {
	Curve     []float64
	Stake     float64
	Years     float64  // elapsed calendar years of the window (365.2425 days)
	Factor    float64  // annualisation factor, AnnualFactor of the calendars of the orders
	FXMissing []string // currencies whose orders have no FX rate and are not in the curve
}

func orderEquityCurve(ods []*ormo.InOutOrder, deps *ReportDeps) (*orderCurve, *errs.Error) {
	if len(ods) == 0 {
		return nil, nil
	}
	initStake := float64(0)
	cfg := deps.configView()
	if cfg == nil || deps.Market == nil || deps.Market.Prices == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime report config and market prices are required")
	}
	nowMS := int64(0)
	if deps.Clock != nil {
		nowMS = deps.Clock.TimeMS()
	}
	var conv *ormo.BaseConv
	var convStart int64
	for key, val := range cfg.WalletAmounts {
		price := deps.Market.Prices.GetCcyPriceAt(nowMS, key, "", com.PriceExpireMS)
		if price < 0 {
			// no live price (only the base currency and pegged currencies are worth 1): the same rates the report
			// converts the orders with, i.e. the configured fx_rates, then the stored FX series at the first order
			if conv == nil {
				conv = deps.baseConv(ods)
				convStart, _ = ormo.CalcTimeRange(ods)
			}
			rate, ok := conv.Convert(1, key, convStart)
			if !ok {
				return nil, errs.NewMsg(core.ErrRunTime, "no valid runtime price for wallet currency: %s", key)
			}
			price = rate
		}
		initStake += val * price
	}
	tf := "1d"
	tfSecs := utils2.TFToSecs(tf)
	tfMsecs := int64(tfSecs * 1000)
	startMS, endMS := ormo.CalcTimeRange(ods)
	if startMS < 100000000000 || endMS < startMS {
		return nil, errs.NewMsg(core.ErrBadConfig, "order equity metrics require valid millisecond timestamps")
	}
	startMS = utils2.AlignTfMSecs(startMS, tfMsecs)
	endMS = utils2.AlignTfMSecs(endMS, tfMsecs) + tfMsecs
	pairOrders := make(map[int32][]*ormo.InOutOrder)
	for _, od := range ods {
		sid := deps.orderSid(od)
		pairOrders[sid] = append(pairOrders[sid], od)
	}
	cumRets, fxMissing, err := calcCumCurveFX(pairOrders, startMS, endMS, tf, initStake, deps)
	if err != nil {
		return nil, err
	}
	return &orderCurve{
		Curve: cumRets, Stake: initStake, Years: float64(endMS-startMS) / (utils.UlcerYearDays * 86400000),
		Factor: AnnualFactor(endMS, deps.orderCalendars(ods)...), FXMissing: fxMissing,
	}, nil
}

func calcMeasures(returns []float64, periods int, riskFree float64) (float64, float64, *errs.Error) {
	sharpeFlt, err := utils.SharpeRatioBy(returns, riskFree, periods, true)
	if err != nil {
		return 0, 0, errs.New(errs.CodeRunTime, err)
	}
	sortineFlt, err := utils.SortinoRatioBy(returns, riskFree, periods, true)
	if err != nil {
		if !errors.Is(err, utils.ErrNoNegativeResults) {
			return sharpeFlt, 0, errs.New(errs.CodeRunTime, err)
		}
		sortineFlt = math.Inf(1)
	}
	return sharpeFlt, sortineFlt, nil
}

func kMeansDurations(durations []int, num int) string {
	slices.Sort(durations)
	diffNum := 1
	for i, val := range durations[1:] {
		if val != durations[i] {
			diffNum += 1
		}
	}
	if diffNum < num {
		if len(durations) == 0 {
			return ""
		}
		num = diffNum
	}
	var d = make([]float64, 0, len(durations))
	for _, dura := range durations {
		d = append(d, float64(dura))
	}
	var res = utils.KMeansVals(d, num)
	if res == nil {
		return ""
	}
	var b strings.Builder
	for _, grp := range res.Clusters {
		grpNum := len(grp.Items)
		var coord int
		if grpNum == 1 {
			coord = int(math.Round(grp.Items[0]))
		} else {
			coord = int(math.Round(grp.Center))
		}
		if coord < 60 {
			b.WriteString(strconv.Itoa(coord))
			b.WriteString("s")
		} else {
			mins := coord / 60
			hours := mins / 60
			lmins := mins % 60
			b.WriteString(strconv.Itoa(hours))
			if hours <= 99 {
				b.WriteString("'")
				b.WriteString(strconv.Itoa(lmins))
			}
		}
		b.WriteString("/")
		b.WriteString(strconv.Itoa(grpNum))
		b.WriteString("  ")
	}
	return b.String()
}

// DumpOrdersCSVWithRuntimeDeps uses the run's timezone and configuration, so
// reports from sibling runtimes do not borrow process-global settings.
func DumpOrdersCSVWithRuntimeDeps(orders []*ormo.InOutOrder, outPath string, deps *biz.RuntimeDeps) error {
	return dumpOrdersCSV(orders, outPath, NewReportDeps(deps))
}

func dumpOrdersCSV(orders []*ormo.InOutOrder, outPath string, deps *ReportDeps) (resultErr error) {
	sort.Slice(orders, func(i, j int) bool {
		var a, b = orders[i], orders[j]
		var ta, tb = a.RealEnterMS(), b.RealEnterMS()
		if ta != tb {
			return ta < tb
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		if a.Strategy != b.Strategy {
			return a.Strategy < b.Strategy
		}
		if a.EnterTag != b.EnterTag {
			return a.EnterTag < b.EnterTag
		}
		if a.Enter.Amount != b.Enter.Amount {
			return a.Enter.Amount < b.Enter.Amount
		}
		return a.ID < b.ID
	})
	dateStr := func(timestamp int64) string { return deps.dateStr(timestamp, "") }
	file, err_ := os.Create(outPath)
	if err_ != nil {
		return err_
	}
	writer := csv.NewWriter(file)
	defer func() {
		writer.Flush()
		resultErr = errors.Join(resultErr, writer.Error(), file.Close())
	}()
	heads := []string{"sid", "symbol", "timeframe", "direction", "leverage", "entAt", "entTag", "entPrice",
		"entAmount", "entCost", "entFee", "exitAt", "exitTag", "exitPrice", "exitAmount", "exitGot",
		"exitFee", "maxPftRate", "maxDrawDown", "profitRate", "profit", "strategy", "funding"}
	if err_ = writer.Write(heads); err_ != nil {
		return err_
	}
	colNum := len(heads)
	for _, od := range orders {
		row := make([]string, colNum)
		row[0] = fmt.Sprintf("%v", od.Sid)
		row[1] = od.Symbol
		row[2] = od.Timeframe
		row[3] = "long"
		if od.Short {
			row[3] = "short"
		}
		row[4] = fmt.Sprintf("%v", od.Leverage)
		row[5] = dateStr(od.RealEnterMS())
		row[6] = od.EnterTag
		if od.Enter != nil {
			row[7], row[8], row[9], row[10] = calcExOrder(od.Enter)
		}
		row[11] = dateStr(od.RealExitMS())
		row[12] = od.ExitTag
		if od.Exit != nil {
			row[13], row[14], row[15], row[16] = calcExOrder(od.Exit)
		}
		// funding is the ledger's own entry of the order (positive = paid), not part of the exit fee
		funding := od.GetInfoFloat64("funding")
		row[22] = strconv.FormatFloat(funding, 'f', 8, 64)
		row[17] = strconv.FormatFloat(od.MaxPftRate, 'f', 4, 64)
		row[18] = strconv.FormatFloat(od.MaxDrawDown, 'f', 4, 64)
		row[19] = strconv.FormatFloat(od.ProfitRate, 'f', 4, 64)
		row[20] = strconv.FormatFloat(od.Profit, 'f', 8, 64)
		row[21] = od.Strategy
		if err_ = writer.Write(row); err_ != nil {
			return err_
		}
	}
	return nil
}

func calcExOrder(od *ormo.ExOrder) (string, string, string, string) {
	price := od.Average
	if price == 0 {
		price = od.Price
	}
	exitGot := price * od.Filled
	priceStr := strconv.FormatFloat(price, 'f', 8, 64)
	amtStr := strconv.FormatFloat(od.Filled, 'f', 8, 64)
	valStr := strconv.FormatFloat(exitGot, 'f', 4, 64)
	feeStr := strconv.FormatFloat(od.FeeQuote, 'f', 8, 64)
	return priceStr, amtStr, valStr, feeStr
}

func (r *BTResult) dumpConfig() {
	cfg := r.runtimeConfig()
	if cfg == nil {
		r.logger().Error("runtime config is unavailable while dumping backtest config")
		return
	}
	data, err := cfg.Desensitize().DumpYaml()
	if err != nil {
		r.logger().Error("marshal config as yaml fail", zap.Error(err))
		return
	}
	outName := fmt.Sprintf("%s/config.yml", r.OutDir)
	// 这里不检查是否存在，直接覆盖，因webUI创建的带有敏感信息
	err_ := os.WriteFile(outName, data, 0644)
	if err_ != nil {
		r.logger().Error("save yaml to file fail", zap.Error(err_))
	}
}

func (r *BTResult) dumpStrategy() {
	stratDir := r.strategyDir()
	if stratDir == "" {
		r.logger().Info("env `BanStratDir` not configured, skip backup strategy")
		return
	}
	pairTfs := map[string]map[int32]string(nil)
	if state := r.runtimeCore(); state != nil {
		pairTfs = state.StrategyTimeFramesSnapshot()
	}
	for name := range pairTfs {
		dname := strings.Split(name, ":")[0]
		curDir, err_ := utils.FindSubPath(stratDir, dname, 3)
		if err_ != nil {
			r.logger().Warn("skip backup strat", zap.String("name", name), zap.Error(err_))
			continue
		}
		tgtDir := fmt.Sprintf("%s/strat_%s", r.OutDir, dname)
		err_ = utils.CopyDirExcluding(curDir, tgtDir, r.OutDir)
		if err_ != nil {
			r.logger().Warn("backup strat fail", zap.String("name", name), zap.Error(err_))
		}
	}
}

func (r *BTResult) dumpStratOutputs(reset bool) {
	groups := make(map[string][]string)
	pairStrats := map[int32]map[string]*strat.TradeStrat(nil)
	if state := r.strategyState(); state != nil {
		pairStrats = state.PairStrategiesView()
	}
	for _, items := range pairStrats {
		for _, stgy := range items {
			rows := stgy.SnapshotOutputs(reset)
			if len(rows) == 0 {
				continue
			}
			groups[stgy.Name] = append(groups[stgy.Name], rows...)
		}
	}
	for name, rows := range groups {
		name = strings.ReplaceAll(name, ":", "_")
		outPath := fmt.Sprintf("%s/%s.log", r.OutDir, name)
		file, err := os.Create(outPath)
		if err != nil {
			r.logger().Error("create strategy output file fail", zap.String("name", name), zap.Error(err))
			continue
		}
		_, err = file.WriteString(strings.Join(rows, "\n"))
		if err != nil {
			r.logger().Error("write strategy output fail", zap.String("name", name), zap.Error(err))
		}
		err = file.Close()
		if err != nil {
			r.logger().Error("close strategy output fail", zap.String("name", name), zap.Error(err))
		}
	}
}

func (r *BTResult) DumpCharts() {
	odNum := make([]float64, 0, len(r.Plots.OdNum))
	for _, v := range r.Plots.OdNum {
		odNum = append(odNum, float64(v))
	}
	jobNum := make([]float64, 0, len(r.Plots.JobNum))
	for _, v := range r.Plots.JobNum {
		jobNum = append(jobNum, float64(v))
	}
	outPath := fmt.Sprintf("%s/assets.html", r.OutDir)
	title := "Real-time Assets/Balances/Unrealized P&L/Withdrawals/Concurrent Orders"
	tplPath := filepath.Join(r.dataDir(), "lines.html")
	tplData, _ := os.ReadFile(tplPath)
	dataList := []*ChartDs{
		{Label: "Real", Data: r.Plots.Real},
		{Label: "Available", Data: r.Plots.Available},
		{Label: "Profit", Data: r.Plots.Profit, Hidden: true},
		{Label: "UnPOL", Data: r.Plots.UnrealizedPOL, Hidden: true},
		{Label: "Withdraw", Data: r.Plots.WithDraw, Hidden: true},
		{Label: "OrderNum", Data: odNum, YAxisID: "yRight", Hidden: true},
		{Label: "JobNum", Data: jobNum, YAxisID: "yRight", Hidden: true},
	}
	if len(r.Plots.More) > 0 {
		dataList = append(dataList, r.Plots.More...)
	}
	err := DumpChart(outPath, title, r.Plots.Labels, 5, tplData, dataList)
	if err != nil {
		r.logger().Error("save assets.html fail", zap.Error(err))
	} else if cerr := WriteCard(r.OutDir, NewCard(dataList[0].Data, dataList[1].Data)); cerr != nil {
		r.logger().Warn("save card.json fail", zap.Error(cerr))
	}
	// Draw cumulative profit curves for each entry tag separately
	// 为入场标签分别绘制累计利润曲线
	if len(r.EntLabels) > 0 {
		outPath = fmt.Sprintf("%s/enters.html", r.OutDir)
		title = "Strategy Enter Tag Cum Profits"
		err = DumpChart(outPath, title, r.EntLabels, 5, nil, r.EntDatasets)
		if err != nil {
			r.logger().Error("Dump EnterTag CumProfits fail", zap.Error(err))
		}
	}
}

func (r *BTResult) Score() float64 {
	return CalcBtScore(r.TotProfitPct, r.ShowDrawDownPct)
}

// dumpDetail writes detail.json (outPath "" = OutDir/detail.json). The file is written whole or not at all (temp file +
// rename); a failure is logged and returned, never swallowed: a run without its detail.json has no result.
func (r *BTResult) dumpDetail(outPath string) *errs.Error {
	if outPath == "" {
		outPath = fmt.Sprintf("%s/detail.json", r.OutDir)
	}
	if r.CreateMS == 0 {
		r.CreateMS = btime.UTCStamp()
	}
	data, err_ := utils2.Marshal(r)
	if err_ != nil {
		r.logger().Error("marshal backtest detail fail", zap.Error(err_))
		return errs.New(errs.CodeMarshalFail, err_)
	}
	tmpPath := outPath + ".tmp"
	err_ = os.WriteFile(tmpPath, data, 0644)
	if err_ == nil {
		err_ = os.Rename(tmpPath, outPath)
	}
	if err_ != nil {
		_ = os.Remove(tmpPath)
		r.logger().Error("write backtest detail fail", zap.String("path", outPath), zap.Error(err_))
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	return nil
}

/*
DelBigObjects 删除大对象引用，避免内存泄露
*/
func (r *BTResult) DelBigObjects() {
	grpList := [][]*RowItem{r.PairGrps, r.DateGrps, r.EnterGrps, r.ExitGrps, r.ProfitGrps}
	for _, gp := range grpList {
		for _, p := range gp {
			p.Orders = nil
			p.Durations = nil
		}
	}
}

func formatUlcer(value *float64, percent bool) string {
	if value == nil {
		return "N/A"
	}
	text := strconv.FormatFloat(*value, 'f', 3, 64)
	if percent {
		text += "%"
	}
	return text
}

// Daily UTC closes are collected before chart decimation. TotalLegal already
// includes withdrawn capital, so withdrawals do not create drawdowns.
func (r *BTResult) recordUlcer(timeMS int64, equity float64) {
	r.dropUlcerTail()
	if r.ulcerDaily.Count() == 0 {
		if r.TotalInvest <= 0 {
			return
		}
		r.ulcerDaily.Add(r.TotalInvest)
		baselineMS := r.StartMS
		if baselineMS == 0 {
			baselineMS = timeMS
		}
		r.ulcerDay = baselineMS / 86400000
		r.ulcerPending = r.TotalInvest
		r.DailyEquity = append(r.DailyEquity, [2]float64{float64(r.ulcerDay * 86400000), r.TotalInvest})
	}
	if timeMS < r.ulcerLastMS {
		return
	}
	day := timeMS / 86400000
	// A mark exactly at midnight is the close of the preceding day.
	if timeMS > r.StartMS && timeMS%86400000 == 0 {
		day--
	}
	for r.ulcerDay < day {
		r.ulcerDaily.Add(r.ulcerPending)
		r.DailyEquity = append(r.DailyEquity, [2]float64{float64((r.ulcerDay + 1) * 86400000), r.ulcerPending})
		r.ulcerDay++
	}
	r.ulcerPending, r.ulcerLastMS = equity, timeMS
}

// calendarUlcer rebuilds the Ulcer accumulator on the observation days of the portfolio: the UTC-day closes of
// DailyEquity (and the open day's pending equity) kept only where the UTC date is a trading day of at least one
// traded market (calendar.UnionTradingDay). The starting equity is always the first observation. A UTC date on
// which no market trades (weekend, holiday) repeats the previous close, so counting it would dilute the index.
func (r *BTResult) calendarUlcer() utils.UlcerAccumulator {
	var a utils.UlcerAccumulator
	if r.Liquidated {
		a.AllowZero()
	}
	dateOf := func(ms int64) int32 {
		t := time.UnixMilli(ms).UTC()
		return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
	}
	for i, row := range r.DailyEquity {
		if i == 0 || calendar.UnionTradingDay(dateOf(int64(row[0])-1), r.obsCals...) {
			a.Add(row[1])
		}
	}
	if calendar.UnionTradingDay(dateOf((r.ulcerDay+1)*86400000-1), r.obsCals...) {
		a.Add(r.ulcerPending)
	}
	return a
}

// dropUlcerTail removes the provisional open-day row of an earlier collectUlcer, so that it is replaced by the real
// close (same key) instead of being repeated, and a repeated collectUlcer does not stack rows.
func (r *BTResult) dropUlcerTail() {
	if r.ulcerTail {
		if n := len(r.DailyEquity); n > 0 {
			r.DailyEquity = r.DailyEquity[:n-1]
		}
		r.ulcerTail = false
	}
}

// applyLiquidation turns the state after a liquidation into the reported result: equity 0 from the liquidation to the
// end of the run window (plot samples, daily equity, drawdown, min assets), so the ratios are not computed on a
// shorter, more flattering window. The caller has already closed the positions.
func (r *BTResult) applyLiquidation(wallets *biz.BanWallets, atMS int64, symbol, reason, cause string) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	r.Liquidated, r.LiquidatedAtMS, r.LiquidatedSymbol, r.LiquidatedReason = true, atMS, symbol, reason
	r.LiquidatedCause = cause
	if r.ulcerDaily.Invalid() || r.ulcerPending < 0 {
		// a daily close <= 0 before the liquidation (the bankruptcy bar itself, or a stale cached unrealized profit) made
		// the Ulcer metrics undefined (UPI stored as 0). The account is at 0 from here on: count such closes as 0.
		var a utils.UlcerAccumulator
		a.AllowZero()
		for i := range r.DailyEquity {
			r.DailyEquity[i][1] = max(r.DailyEquity[i][1], 0)
			a.Add(r.DailyEquity[i][1])
		}
		r.ulcerDaily = a
		r.ulcerPending = max(r.ulcerPending, 0)
	}
	r.ulcerDaily.AllowZero()
	plotMS := max(atMS, r.lastPlotMS)
	r.logPlot(wallets, plotMS, -1, 0)
	if n := len(r.Plots.Real); n > 0 {
		r.Plots.Available[n-1], r.Plots.UnrealizedPOL[n-1] = 0, 0
	}
	r.MinReal = 0
	if r.MaxReal > 0 {
		r.MaxDrawDownPct = 100
		r.MaxDrawDownVal = r.MaxReal
	}
	if r.TmpDrawDown != nil {
		r.TmpDrawDown.SetEnd(atMS, 0)
	}
	// keep the sampling density of the pre-liquidation curve over the zero tail (capped), then close at the window end
	if endMS := r.EndMS; endMS > plotMS && len(r.Plots.Real) > 0 {
		step := int64(0)
		if n := int64(len(r.Plots.Real)); r.StartMS > 0 && plotMS > r.StartMS {
			step = (plotMS - r.StartMS) / n
		}
		count := int64(1)
		if step > 0 {
			count = min((endMS-plotMS)/step, int64(ShowNum*4))
		}
		last := len(r.Plots.Real) - 1
		for i := int64(1); i <= count; i++ {
			ms := plotMS + (endMS-plotMS)*i/count
			r.Plots.Labels = append(r.Plots.Labels, btime.MSToTime(ms).Format(core.DefaultDateFmt))
			r.Plots.OdNum = append(r.Plots.OdNum, 0)
			r.Plots.JobNum = append(r.Plots.JobNum, r.Plots.JobNum[last])
			r.Plots.Real = append(r.Plots.Real, 0)
			r.Plots.Available = append(r.Plots.Available, 0)
			r.Plots.Profit = append(r.Plots.Profit, r.Plots.Profit[last])
			r.Plots.UnrealizedPOL = append(r.Plots.UnrealizedPOL, 0)
			r.Plots.WithDraw = append(r.Plots.WithDraw, r.Plots.WithDraw[last])
		}
		r.lastPlotMS = endMS
		r.recordUlcer(endMS, 0)
	}
}

func (r *BTResult) collectUlcer() {
	years := float64(r.EndMS-r.StartMS) / (utils.UlcerYearDays * 86400000)
	if r.ulcerDaily.Count() > 0 {
		a := r.ulcerDaily
		a.Add(r.ulcerPending)
		r.dropUlcerTail()
		if hasCalendarDays(r.obsCals) {
			a = r.calendarUlcer()
		}
		tailKey := float64((r.ulcerDay + 1) * 86400000)
		if n := len(r.DailyEquity); n == 0 || r.DailyEquity[n-1][0] < tailKey {
			r.DailyEquity = append(r.DailyEquity, [2]float64{tailKey, r.ulcerPending})
			r.ulcerTail = true
		}
		r.UlcerIndex, r.UlcerPerformanceIndex, _ = a.Performance(years, 0)
		r.UlcerSource = "daily_equity"
		return
	}
	// Historical chart samples cannot recover drawdowns lost to decimation.
}

// freshEquity: the logged equity is read from the open orders (default; off only with bt_fresh_equity: false, see config.Config.FreshEquity).
func (r *BTResult) freshEquity() bool {
	deps := r.reportRuntimeDeps()
	if deps == nil || deps.Config == nil {
		return false
	}
	return deps.Config.View().FreshEquity()
}

// equityNow is the account value for the equity curve: the wallet total with its cached unrealized profit (bt_fresh_equity: false), or
// by default the balance plus the open orders' profit read now (BanWallets.EquityWithOrders, the same value the
// bankruptcy check uses; bt_fresh_equity: false keeps the cache).
func (r *BTResult) equityNow(wallets *biz.BanWallets) float64 {
	if !r.freshEquity() {
		return wallets.TotalLegal(nil, true)
	}
	deps := r.reportRuntimeDeps()
	if deps.Orders == nil {
		return wallets.TotalLegal(nil, true)
	}
	openOds, lock := deps.Orders.GetOpenODs(r.reportAccount())
	lock.Lock()
	open := make([]*ormo.InOutOrder, 0, len(openOds))
	for _, od := range openOds {
		open = append(open, od)
	}
	lock.Unlock()
	return wallets.EquityWithOrders(open)
}

func (r *BTResult) logState(startMS, timeMS int64, odNum int) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.StartMS == 0 {
		r.StartMS = startMS
	}
	r.EndMS = timeMS
	wallets := r.reportWallet()
	if wallets == nil {
		return
	}
	totalLegal := r.equityNow(wallets)
	r.recordUlcer(timeMS, totalLegal)
	r.MinReal = min(r.MinReal, totalLegal)
	if totalLegal > r.MaxReal {
		r.MaxReal = totalLegal
		r.TmpDrawDown = &core.TimeValueRange{
			StartMS:    timeMS,
			StartValue: totalLegal,
			StopMS:     timeMS,
			StopValue:  totalLegal,
		}
		r.DrawDowns = append(r.DrawDowns, r.TmpDrawDown)
	} else if totalLegal < r.MaxReal {
		drawDownPct := (r.MaxReal - totalLegal) * 100 / r.MaxReal
		r.MaxDrawDownPct = max(r.MaxDrawDownPct, drawDownPct)
		if r.TmpDrawDown != nil && totalLegal < r.TmpDrawDown.StopValue {
			r.TmpDrawDown.SetEnd(timeMS, totalLegal)
		}
		r.MaxDrawDownVal = max(r.MaxDrawDownVal, r.MaxReal-totalLegal)
		maxOccupy := r.MaxReal - wallets.AvaLegal(nil)
		r.MaxFundOccup = max(r.MaxFundOccup, maxOccupy)
		pairNum := 0
		if state := r.runtimeCore(); state != nil {
			pairNum = len(state.AdmissionPairs())
		}
		if pairNum > 0 {
			r.MaxOccupForPair = max(r.MaxOccupForPair, maxOccupy/float64(pairNum))
		}
	}
	if r.TimeNum%r.PlotEvery != 0 {
		if odNum > r.Plots.tmpOdNum {
			r.Plots.tmpOdNum = odNum
		}
		return
	}
	if r.Plots.tmpOdNum > odNum {
		odNum = r.Plots.tmpOdNum
	}
	r.Plots.tmpOdNum = 0
	splStep := 5
	if len(r.Plots.Real) >= ShowNum*splStep {
		// Check whether there is too much data and resample if the total number of samples exceeds 5 times
		// 检查数据是否太多，超过采样总数5倍时，进行重采样
		r.PlotEvery *= splStep
		oldNum := len(r.Plots.Real)
		newNum := oldNum / splStep
		plots := &PlotData{
			Labels:        make([]string, 0, newNum),
			OdNum:         make([]int, 0, newNum),
			JobNum:        make([]int, 0, newNum),
			Real:          make([]float64, 0, newNum),
			Available:     make([]float64, 0, newNum),
			UnrealizedPOL: make([]float64, 0, newNum),
			WithDraw:      make([]float64, 0, newNum),
		}
		for i := 0; i < oldNum; i += splStep {
			plots.Labels = append(plots.Labels, r.Plots.Labels[i])
			plots.OdNum = append(plots.OdNum, slices.Max(r.Plots.OdNum[i:i+splStep]))
			plots.JobNum = append(plots.JobNum, slices.Max(r.Plots.JobNum[i:i+splStep]))
			plots.Real = append(plots.Real, r.Plots.Real[i])
			plots.Available = append(plots.Available, r.Plots.Available[i])
			plots.Profit = append(plots.Profit, r.Plots.Profit[i])
			plots.UnrealizedPOL = append(plots.UnrealizedPOL, r.Plots.UnrealizedPOL[i])
			plots.WithDraw = append(plots.WithDraw, r.Plots.WithDraw[i])
		}
		r.Plots = plots
		return
	}
	r.logPlot(wallets, timeMS, odNum, totalLegal)
}

func (r *BTResult) logPlot(wallets *biz.BanWallets, timeMS int64, odNum int, totalLegal float64) {
	if wallets == nil {
		return
	}
	if timeMS < r.lastPlotMS {
		r.logger().Error("backtest plot time moved backwards",
			zap.Int64("last_ms", r.lastPlotMS), zap.Int64("current_ms", timeMS))
		return
	}
	if odNum < 0 {
		odNum = 0
		account := r.reportAccount()
		deps := r.reportRuntimeDeps()
		if deps.Orders != nil {
			odNum = deps.Orders.OpenNum(account, ormo.InOutStatusPartEnter)
		}
	}
	jobNum := 0
	jobMap := r.strategyJobs(wallets.Account)
	for _, jobs := range jobMap {
		for _, j := range jobs {
			if j.CheckMS+j.Env.TFMSecs >= timeMS {
				jobNum += 1
			}
		}
	}
	if totalLegal < 0 {
		totalLegal = r.equityNow(wallets)
	}
	avaLegal := wallets.AvaLegal(nil)
	profitLegal := wallets.UnrealizedPOLLegal(nil)
	if r.freshEquity() {
		profitLegal = totalLegal - wallets.TotalLegal(nil, false)
	}
	drawLegal := wallets.GetWithdrawLegal(nil)
	r.recordUlcer(timeMS, totalLegal)
	// The asset merger parses these timezone-less labels as UTC timestamps.
	curDate := btime.MSToTime(timeMS).Format(core.DefaultDateFmt)
	r.donePftLegal += r.doneProfits(r.histOdOff)
	r.histOdOff = len(r.historyOrders())
	if timeMS == r.lastPlotMS && len(r.Plots.Labels) > 0 {
		last := len(r.Plots.Labels) - 1
		r.Plots.Labels[last] = curDate
		r.Plots.OdNum[last] = odNum
		r.Plots.JobNum[last] = jobNum
		r.Plots.Real[last] = totalLegal
		r.Plots.Available[last] = avaLegal
		r.Plots.Profit[last] = r.donePftLegal
		r.Plots.UnrealizedPOL[last] = profitLegal
		r.Plots.WithDraw[last] = drawLegal
		return
	}
	r.lastPlotMS = timeMS
	r.Plots.Labels = append(r.Plots.Labels, curDate)
	r.Plots.OdNum = append(r.Plots.OdNum, odNum)
	r.Plots.JobNum = append(r.Plots.JobNum, jobNum)
	r.Plots.Real = append(r.Plots.Real, totalLegal)
	r.Plots.Available = append(r.Plots.Available, avaLegal)
	r.Plots.Profit = append(r.Plots.Profit, r.donePftLegal)
	r.Plots.UnrealizedPOL = append(r.Plots.UnrealizedPOL, profitLegal)
	r.Plots.WithDraw = append(r.Plots.WithDraw, drawLegal)
}

// CalcMeasuresByReal real & rangeSecs are required. tf is the period of the annualisation (1d) and factor the number
// of such periods per year, AnnualFactor of the portfolio's calendars (365 for 24x7 markets); an empty tf means
// tf=1d, factor=calendar.AnnualWindowDays (a 24x7 portfolio: a caller with a session calendar passes its own
// AnnualFactor). riskFree=0
func CalcMeasuresByReal(real []float64, rangeSecs int64, tf string, factor int, riskFree float64) (float64, float64, *errs.Error) {
	inLen := len(real)
	if inLen <= 1 {
		return 0, 0, nil
	}
	if tf == "" {
		tf, factor = "1d", calendar.AnnualWindowDays
	}
	tfSecs := utils2.TFToSecs(tf)
	yearSecs := utils2.TFToSecs("1y")
	// 期望数量=时间范围/年*年内周期数
	expNum := int(float64(rangeSecs) / float64(yearSecs) * float64(factor))
	rate := float64(inLen) / float64(expNum)
	step, smpNum := 1, 0
	if rate < 0.7 {
		// 输入数量远小于给定时间周期，使用输入数量对应周期
		smpNum = inLen
		tfSecs = int(float64(tfSecs) / rate)
	} else {
		// 输入数量远多于给定周期，计算采样步长
		// A range shorter than one period gives an infinite rate, whose
		// integer conversion is platform dependent. Sample every input then.
		if expNum > 0 {
			step = max(1, int(math.Round(rate)))
		}
		smpNum = inLen / step
		if smpNum <= 0 {
			return 0, 0, nil
		}
		tfSecs = int(rangeSecs) / smpNum
	}
	if tfSecs <= 0 {
		return 0, 0, nil
	}
	factor = yearSecs / tfSecs
	prevVal := real[0]
	inReturns := make([]float64, 0, smpNum+1)
	cumRets := make([]float64, 0, smpNum+1)
	for i := step; i < inLen; i += step {
		curVal := real[i]
		retVal := (curVal - prevVal) / prevVal
		if math.IsInf(retVal, 0) || math.IsNaN(retVal) {
			retVal = 0
		}
		inReturns = append(inReturns, retVal)
		prevVal = curVal
		cumRets = append(cumRets, curVal)
	}
	if len(inReturns) <= 1 {
		return 0, 0, nil
	}
	sharpe, sortino, err := calcMeasures(inReturns, factor, riskFree)
	if err != nil {
		return 0, 0, err
	}
	sharpe = utils.NanInfTo(sharpe, 0)
	sortino = utils.NanInfTo(sortino, 0)
	return sharpe, sortino, nil
}

func selectPairs(r *BTResult, name string) []string {
	fn, ok := GetPairPicker(name)
	if !ok {
		r.logger().Warn("PairPickers not found", zap.String("name", name))
		return nil
	}
	return fn(r)
}

func ParseBtResult(path string) (*BTResult, *errs.Error) {
	data, err_ := os.ReadFile(path)
	if err_ != nil {
		return nil, errs.New(errs.CodeIOReadFail, err_)
	}
	var res = BTResult{}
	err_ = utils2.Unmarshal(data, &res, utils2.JsonNumDefault)
	if err_ != nil {
		return nil, errs.New(errs.CodeUnmarshalFail, err_)
	}
	return &res, nil
}

func CalcBtScore(profitPct, drawDownPct float64) float64 {
	var score float64
	if profitPct <= 0 {
		score = profitPct
	} else {
		// 盈利时返回无回撤收益率
		score = profitPct * math.Pow(1-drawDownPct/100, 1.5)
	}
	return utils.NanInfTo(score, 0)
}

/*
DumpEnterTagCumProfits

export line chart of cumulative profit based on entry tag statistics

按入场信号统计累计利润导出折线图
*/

// DumpEnterTagCumProfitsWithRuntimeDeps exports an entry-tag cumulative-profit
// chart with the supplied runtime's display configuration.
func DumpEnterTagCumProfitsWithRuntimeDeps(path string, odList []*ormo.InOutOrder, xNum int, deps *biz.RuntimeDeps) *errs.Error {
	return dumpEnterTagCumProfitsWithDeps(path, odList, xNum, NewReportDeps(deps))
}

func dumpEnterTagCumProfitsWithDeps(path string, odList []*ormo.InOutOrder, xNum int, deps *ReportDeps) *errs.Error {
	labels, dsList := calcGroupEndProfitsWithDeps(odList, func(o *ormo.InOutOrder) string {
		return fmt.Sprintf("%v:%v", o.Strategy, o.EnterTag)
	}, xNum, deps)
	if len(dsList) == 0 {
		return nil
	}
	title := "Strategy Enter Tag Cum Profits"
	err := DumpChart(path, title, labels, 5, nil, dsList)
	return err
}

/*
CalcGroupEndProfits

calculate cumulative profit curve data for orders (directly using profit accumulation when closing positions)

生成订单累计利润曲线数据（直接使用平仓时利润累加）
*/

// CalcGroupEndProfitsWithRuntimeDeps calculates closed-order profit curves
// with the supplied runtime's display configuration.
func CalcGroupEndProfitsWithRuntimeDeps(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *biz.RuntimeDeps) ([]string, []*ChartDs) {
	return calcGroupEndProfitsWithDeps(odList, genKey, xNum, NewReportDeps(deps))
}

func calcGroupEndProfitsWithDeps(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *ReportDeps) ([]string, []*ChartDs) {
	if len(odList) == 0 {
		return nil, nil
	}
	if xNum <= 0 {
		xNum = 1
	}
	orders := slices.Clone(odList)
	sort.SliceStable(orders, func(i, j int) bool {
		a, b := orders[i], orders[j]
		if ta, tb := a.RealExitMS(), b.RealExitMS(); ta != tb {
			return ta < tb
		}
		if ta, tb := a.RealEnterMS(), b.RealEnterMS(); ta != tb {
			return ta < tb
		}
		return a.ID < b.ID
	})
	startMs := int64(math.MaxInt64)
	endMs := int64(0)
	tagMap := make(map[string][]*TimeVal)
	groupOrder := make([]string, 0, 8)
	for _, od := range orders {
		startMs = min(startMs, od.RealEnterMS())
		endMs = max(endMs, od.RealExitMS())
		key := genKey(od)
		items, exists := tagMap[key]
		if !exists {
			groupOrder = append(groupOrder, key)
		}
		curVal := float64(0)
		if len(items) > 0 {
			curVal = items[len(items)-1].Value
		}
		tagMap[key] = append(items, &TimeVal{Time: od.RealExitMS(), Value: curVal + od.Profit})
	}
	if endMs < startMs {
		endMs = startMs
	}
	spanMs := endMs - startMs
	sampleTime := func(i int) int64 {
		if i == xNum {
			return endMs
		}
		return startMs + spanMs*int64(i)/int64(xNum)
	}
	labels := make([]string, xNum+1)
	for i := range labels {
		labels[i] = deps.dateStr(sampleTime(i), "")
	}
	var res []*ChartDs
	for _, tag := range groupOrder {
		items := tagMap[tag]
		arr := make([]float64, xNum+1)
		i := 0
		curVal := float64(0)
		for j := range arr {
			curMs := sampleTime(j)
			for i < len(items) && items[i].Time <= curMs {
				curVal = items[i].Value
				i += 1
			}
			arr[j] = curVal
		}
		res = append(res, &ChartDs{
			Label: tag,
			Data:  arr,
		})
	}
	return labels, res
}

/*
CalcGroupCumProfits

calculate cumulative profit curve data for orders (obtain K-line and calculate real-time cumulative profit for open positions)

生成订单累计利润曲线数据（获取K线，计算实时持仓累计利润）
*/

// CalcGroupCumProfitsWithRuntimeDeps calculates cumulative profit curves from
// one runtime's symbol catalog, storage owner, and display configuration.
func CalcGroupCumProfitsWithRuntimeDeps(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *biz.RuntimeDeps) ([]string, []*ChartDs, *errs.Error) {
	return calcGroupCumProfitsWithDeps(odList, genKey, xNum, NewReportDeps(deps))
}

func calcGroupCumProfitsWithDeps(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *ReportDeps) ([]string, []*ChartDs, *errs.Error) {
	if len(odList) == 0 {
		return nil, nil, nil
	}
	if err := deps.validateSeries(); err != nil {
		return nil, nil, err
	}
	groups := make(map[string]map[int32][]*ormo.InOutOrder)
	groupOrder := make([]string, 0, 8)
	minTimeMS, maxTimeMS := int64(math.MaxInt64), int64(0)
	for _, od := range odList {
		key := genKey(od)
		odMap, ok1 := groups[key]
		if !ok1 {
			odMap = make(map[int32][]*ormo.InOutOrder)
			groups[key] = odMap
			groupOrder = append(groupOrder, key)
		}
		sid := deps.orderSid(od)
		odMap[sid] = append(odMap[sid], od)
		minTimeMS = min(minTimeMS, od.RealEnterMS())
		maxTimeMS = max(maxTimeMS, od.RealExitMS())
	}
	unitSecs := int((maxTimeMS-minTimeMS)/1000) / xNum
	tf := utils.RoundSecsTF(max(unitSecs, 60))
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	startMS := utils2.AlignTfMSecs(minTimeMS, tfMSecs)
	endMS := utils2.AlignTfMSecs(maxTimeMS, tfMSecs) + tfMSecs
	var result []*ChartDs
	maxXNum := 0
	for _, key := range groupOrder {
		pairMap := groups[key]
		cumRets, err := calcCumCurveWithDeps(pairMap, startMS, endMS, tf, 0, deps)
		if err != nil {
			return nil, nil, err
		}
		maxXNum = max(maxXNum, len(cumRets))
		result = append(result, &ChartDs{
			Label: key,
			Data:  cumRets,
		})
	}
	var labels = make([]string, 0, maxXNum)
	curMS := startMS
	lay := core.DefaultDateFmt
	if int(tfMSecs/1000) >= utils2.TFToSecs("1d") {
		lay = "2006-01-02"
	}
	for i := 0; i < maxXNum; i++ {
		labels = append(labels, deps.dateStr(curMS, lay))
		curMS += tfMSecs
	}
	return labels, result, nil
}

// calcCumCurveWithDeps is calcCumCurveFX without the unavailable-FX list (chart callers).
func calcCumCurveWithDeps(pairOrders map[int32][]*ormo.InOutOrder, startMS, endMS int64, tf string, baseVal float64, deps *ReportDeps) ([]float64, *errs.Error) {
	cum, _, err := calcCumCurveFX(pairOrders, startMS, endMS, tf, baseVal, deps)
	return cum, err
}

// calcCumCurveFX is the cumulative profit curve of the orders in the account base currency. On the 1d timeframe
// of a portfolio with a non-24x7 calendar a unit is a trading day of the union of the markets' calendars
// (ormo.CalcDayReturns); otherwise a unit is a tf period of the epoch grid (ormo.CalcUnitReturnsConv, which is
// ormo.CalcUnitReturns for a single-currency account). fxMissing lists the currencies whose orders could not be
// converted and are therefore not in the curve.
func calcCumCurveFX(pairOrders map[int32][]*ormo.InOutOrder, startMS, endMS int64, tf string, baseVal float64, deps *ReportDeps) ([]float64, []string, *errs.Error) {
	if err := deps.validateSeries(); err != nil {
		return nil, nil, err
	}
	var glbRets []float64
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	var allOrders []*ormo.InOutOrder
	pairs := sortedPairSids(pairOrders)
	instruments := make(map[int32]*orm.Instrument, len(pairs))
	var cals []*calendar.Calendar
	for _, pair := range pairs {
		exs, err := deps.pairInstrument(pair, pairOrders[pair])
		if err != nil {
			return nil, nil, err
		}
		instruments[pair] = exs
		cals = append(cals, exs.Calendar())
		allOrders = append(allOrders, pairOrders[pair]...)
	}
	conv := deps.baseConv(allOrders)
	var grid *ormo.DayGrid
	if tfMSecs == dayMS && hasCalendarDays(cals) {
		grid = ormo.NewDayGrid(startMS, endMS-1, cals...)
	}
	var fxMissing []string
	for _, pair := range pairs {
		orders := pairOrders[pair]
		exs := instruments[pair]
		var res ormo.DayReturns
		if grid != nil {
			closes, err := reportDayCloses(deps, exs, grid, startMS, endMS)
			if err != nil {
				return nil, nil, err
			}
			res = ormo.CalcDayReturns(orders, closes, grid, exs.Calendar(), conv)
		} else {
			_, closes, err := getOHLCVNoLackWithDeps(deps, exs, tf, startMS, endMS, tfMSecs)
			if err != nil {
				return nil, nil, err
			}
			// 计算每日回报
			res = ormo.CalcUnitReturnsConv(orders, closes, startMS, endMS, tfMSecs, conv)
		}
		fxMissing = addMissing(fxMissing, res.FXMissing...)
		if glbRets == nil {
			glbRets = res.Returns
		} else {
			for i, v := range res.Returns {
				glbRets[i] += v
			}
		}
	}
	// 计算累计回报
	var cumRets = make([]float64, len(glbRets))
	sumRet := baseVal
	for i, v := range glbRets {
		sumRet += v
		cumRets[i] = sumRet
	}
	return cumRets, fxMissing, nil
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

func getOHLCVNoLackWithDeps(deps *ReportDeps, exs *orm.Instrument, tf string, startMS, endMS, tfMSecs int64) ([]*banexg.Kline, []float64, *errs.Error) {
	queryEndMS := deps.replayQueryEndMS(endMS)
	if queryEndMS <= startMS {
		return nil, nil, nil
	}
	if exs == nil {
		return nil, nil, errs.NewMsg(core.ErrInvalidSymbol, "report symbol is required")
	}
	queries, release, err := deps.queries(exs)
	if err != nil {
		return nil, nil, err
	}
	defer release()
	_, bars, err := queries.GetOHLCV(exs, tf, startMS, queryEndMS, 0, false)
	return fillReportOHLCVLacks(bars, err, startMS, endMS, tfMSecs)
}

func fillReportOHLCVLacks(bars []*banexg.Kline, err *errs.Error, startMS, endMS, tfMSecs int64) ([]*banexg.Kline, []float64, *errs.Error) {
	if err != nil {
		return nil, nil, err
	}
	var closes []float64
	if len(bars) > 0 {
		bars, _ = utils.FillOHLCVLacks(bars, startMS, endMS, tfMSecs)
		closes = make([]float64, len(bars))
		for i, b := range bars {
			closes[i] = b.Close
		}
	}
	return bars, closes, nil
}

func calcBtResultWithDeps(odList []*ormo.InOutOrder, funds map[string]float64, outDir string, deps *ReportDeps) (*BTResult, *errs.Error) {
	btRes := NewBTResult()
	btRes.reportDeps = deps
	if err := deps.validateResult(); err != nil {
		return nil, err
	}
	if len(odList) == 0 {
		return btRes, nil
	}
	var err *errs.Error
	wallets := biz.InitFakeWalletsWithRuntimeDeps(deps.bizRuntimeDeps())
	if wallets == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "report wallet is required")
	}
	wallets.SetWallets(funds)
	wallets.TryUpdateStakePctAmt()
	totalLegal := wallets.TotalLegal(nil, false)
	if totalLegal == 0 {
		return nil, errs.NewMsg(errs.CodeRunTime, "TotalLegal of wallets is empty")
	}
	// 更新起止时间、最小周期
	var startMS = odList[0].RealEnterMS()
	var endMS = odList[0].RealExitMS()
	var tfSecs = utils2.TFToSecs(odList[0].Timeframe)
	pairOrders := make(map[int32][]*ormo.InOutOrder)
	hitSlTp := 0
	for _, od := range odList {
		enterAt := od.RealEnterMS()
		if enterAt > 0 && enterAt < startMS {
			startMS = enterAt
		}
		endMS = max(endMS, od.RealExitMS())
		curSecs := utils2.TFToSecs(od.Timeframe)
		tfSecs = min(tfSecs, curSecs)
		sid := deps.orderSid(od)
		pairOrders[sid] = append(pairOrders[sid], od)
		if od.GetInfoString(ormo.OdInfoSLTP) == "yes" {
			hitSlTp += 1
		}
	}
	btRes.HitSlTp = hitSlTp
	tfMSecs := int64(tfSecs * 1000)
	startMS = utils2.AlignTfMSecs(startMS, tfMSecs)
	endMS = utils2.AlignTfMSecs(endMS, tfMSecs) + tfMSecs
	btRes.StartMS = startMS
	btRes.EndMS = endMS
	btRes.OrderNum = len(odList)
	tf := utils2.SecsToTF(tfSecs)
	// 获取各个品种信息
	pairStats, err := calcPairStats(pairOrders, startMS, endMS, tf, deps)
	if err != nil {
		return nil, err
	}
	// 检查计算结果是否正确
	numMap := make(map[int]int)
	failMap := make(map[string]float64)
	for _, sta := range pairStats {
		key := len(sta.KLines)
		if len(sta.Returns) != key {
			return nil, errs.NewMsg(errs.CodeRunTime, "%s len(Klines) != len(Returns)", sta.Symbol)
		}
		num, _ := numMap[key]
		numMap[key] = num + 1
		profitSum := float64(0)
		for _, od := range sta.Orders {
			profitSum += od.Profit
		}
		retSum := floats.Sum(sta.Returns)
		diffRate := math.Abs(profitSum-retSum) / max(profitSum, retSum)
		if diffRate > 0.03 {
			failMap[sta.Symbol] = math.Round(diffRate * 100)
		}
	}
	if len(numMap) > 1 {
		return nil, errs.NewMsg(errs.CodeRunTime, "pairStats len not same: %v", numMap)
	}
	if len(failMap) > 0 {
		btRes.logger().Warn("Sum(Returns) and Sum(Profits) differs too much", zap.Any("pair pcts", failMap))
	}
	odList = reportReplayOrder(odList)
	if deps.Core != nil {
		deps.Core.SetPairs(sortedPairSids(pairOrders), nil)
	}
	btRes.logPlot(wallets, startMS, 0, totalLegal)
	btRes.MaxReal = totalLegal
	btRes.MinReal = totalLegal
	btRes.TotalInvest = totalLegal
	offsetMS := min(tfMSecs/2, 120000) // 定位到K线后120s，避免整点时订单尚未成交
	curAlignMS := startMS
	openOds, lock := deps.Orders.GetOpenODs(deps.account())
	nextOd, failEnter := 0, 0
	for curAlignMS < endMS {
		barStartMs := curAlignMS
		curAlignMS += tfMSecs
		curMS := curAlignMS + offsetMS
		// 更新所有品种价格
		prices := make(map[int32]float64)
		var pricePoints []com.PricePoint
		for _, sta := range pairStats {
			for sta.Idx < len(sta.KLines) {
				bar := sta.KLines[sta.Idx]
				if bar.Time < barStartMs {
					sta.Idx++
					continue
				}
				if bar.Time == barStartMs {
					sta.Idx++
					prices[sta.ID] = bar.Close
					pricePoints = append(pricePoints, com.PricePoint{Ins: sta.Instrument, Price: bar.Close})
				}
				break
			}
		}
		if deps.Clock != nil {
			deps.Clock.SetTimeMS(curMS)
		}
		deps.Market.Prices.SetPricesAt(curMS, pricePoints, "")
		for _, sta := range pairStats {
			if price, ok := prices[sta.ID]; ok && len(sta.Orders) > 0 {
				wallets.ObserveMark(int32(sta.Orders[0].Sid), curMS, price)
			}
		}
		// 更新当前持仓订单
		lock.Lock()
		openList := reportOpenOrderViewWithDeps(openOds, deps)
		lock.Unlock()
		for _, od := range openList {
			if od.RealExitMS() < curMS {
				if rErr := wallets.ReplayFill(od, false); rErr != nil {
					return nil, errs.New(errs.CodeRunTime, rErr)
				}
				deps.Orders.AddHistoricalOrder(od)
				lock.Lock()
				delete(openOds, od.ID)
				lock.Unlock()
			}
		}
		for nextOd < len(odList) {
			od := odList[nextOd]
			if od.RealEnterMS() < curMS {
				nextOd += 1
				if od.RealExitMS() > curMS {
					// the recorded entry is replayed into the account ledger as a fact
					if rErr := wallets.ReplayFill(od, true); rErr != nil {
						failEnter += 1
						continue
					}
					lock.Lock()
					openOds[od.ID] = od
					lock.Unlock()
				}
			} else {
				break
			}
		}
		// 更新状态
		lock.Lock()
		openNum := len(openOds)
		btRes.MaxOpenOrders = max(btRes.MaxOpenOrders, openNum)
		lock.Unlock()
		if due, _ := wallets.LiquidationDue(); due {
			return nil, errs.NewMsg(core.ErrLiquidation, "Account Wallet Liquidation")
		}
		btRes.BarNum += len(prices)
		btRes.TimeNum += 1
		btRes.logState(barStartMs, curAlignMS, openNum)
	}
	if failEnter > 0 {
		btRes.logger().Warn("skip enter failed orders", zap.Int("num", failEnter))
	}
	// 退出终止时尚未退出的订单
	lock.Lock()
	openList := reportOpenOrderViewWithDeps(openOds, deps)
	lock.Unlock()
	for _, od := range openList {
		if rErr := wallets.ReplayFill(od, false); rErr != nil {
			return nil, errs.New(errs.CodeRunTime, rErr)
		}
		lock.Lock()
		delete(openOds, od.ID)
		lock.Unlock()
	}
	btRes.logState(curAlignMS, curAlignMS, 0)
	// 统计结果并输出
	for _, od := range odList {
		deps.Orders.AddHistoricalOrder(od)
	}
	if err := btRes.Collect(); err != nil {
		return nil, err
	}
	btRes.logger().Info("BackTest Reports:\n" + btRes.cmdReports(odList))
	if outDir != "" {
		btRes.OutDir = outDir
		if err := btRes.dumpBtFiles(true); err != nil {
			return nil, err
		}
		btRes.logger().Info("Saved", zap.String("at", outDir))
	}
	if btRes.CalcDiff > 0.01 {
		btRes.logger().Error("TotInvestment + TotProfit != FinalBalance, may be bug, please report on github",
			zap.Float64("total_invest", btRes.TotalInvest), zap.Float64("total_profit", btRes.TotProfit),
			zap.Float64("final_balance", btRes.FinBalance), zap.Float64("final_withdraw", btRes.FinWithdraw),
			zap.Float64("calc_diff", btRes.CalcDiff))
	}
	return btRes, nil
}

func reportOpenOrderViewWithDeps(orders map[int64]*ormo.InOutOrder, deps *ReportDeps) []*ormo.InOutOrder {
	result := utils2.ValsOfMap(orders)
	strict := deps.orderedBacktest()
	if strict {
		slices.SortFunc(result, func(a, b *ormo.InOutOrder) int {
			if order := cmp.Compare(a.RealEnterMS(), b.RealEnterMS()); order != 0 {
				return order
			}
			return cmp.Compare(a.ID, b.ID)
		})
	}
	return result
}

func reportReplayOrder(orders []*ormo.InOutOrder) []*ormo.InOutOrder {
	result := slices.Clone(orders)
	slices.SortStableFunc(result, func(a, b *ormo.InOutOrder) int {
		if order := cmp.Compare(a.RealEnterMS(), b.RealEnterMS()); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return result
}

type PairStat struct {
	*orm.Instrument
	Orders  []*ormo.InOutOrder
	KLines  []*banexg.Kline
	Returns []float64
	Idx     int
}

// CalcPairStatsWithRuntimeDeps resolves symbols and series through one
// explicit runtime. It never consults the package-level ORM catalog.
func CalcPairStatsWithRuntimeDeps(pairOrders map[int32][]*ormo.InOutOrder, startMS, endMS int64, tf string, deps *biz.RuntimeDeps) ([]*PairStat, *errs.Error) {
	return calcPairStats(pairOrders, startMS, endMS, tf, NewReportDeps(deps))
}

func calcPairStats(pairOrders map[int32][]*ormo.InOutOrder, startMS, endMS int64, tf string, deps *ReportDeps) ([]*PairStat, *errs.Error) {
	if err := deps.validateSeries(); err != nil {
		return nil, err
	}
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	var result = make([]*PairStat, 0, len(pairOrders))
	pairs := sortedPairSids(pairOrders)
	for _, pair := range pairs {
		orders := pairOrders[pair]
		var exs *orm.Instrument
		var err *errs.Error
		exs, err = deps.pairInstrument(pair, orders)
		if err != nil {
			return nil, err
		}
		var bars []*banexg.Kline
		var closes []float64
		bars, closes, err = getOHLCVNoLackWithDeps(deps, exs, tf, startMS, endMS, tfMSecs)
		if err != nil {
			return nil, err
		}
		// 计算每日回报
		returns, _, _ := ormo.CalcUnitReturns(orders, closes, startMS, endMS, tfMSecs)
		result = append(result, &PairStat{
			Orders:     orders,
			Instrument: exs,
			KLines:     bars,
			Returns:    returns,
		})
	}
	return result, nil
}

type TimeVal struct {
	Time  int64
	Value float64
}

/*
SampleOdNums
对一系列订单在整个时间范围的每个时间节点采样计算
*/
func SampleOdNums(odList []*ormo.InOutOrder, num int) ([]int, int64, int64) {
	if len(odList) == 0 {
		return make([]int, num), 0, 0
	}
	sort.Slice(odList, func(i, j int) bool {
		return odList[i].RealEnterMS() < odList[j].RealEnterMS()
	})
	nums := make([]int, num)
	minTimeMS, maxTimeMS := odList[0].RealEnterMS(), int64(0)
	for _, od := range odList {
		maxTimeMS = max(od.RealExitMS(), maxTimeMS)
	}
	gapMS := (maxTimeMS - minTimeMS) / int64(num)
	if gapMS == 0 {
		return make([]int, num), 0, 0
	}
	for _, od := range odList {
		startIdx := int((od.RealEnterMS() - minTimeMS) / gapMS)
		endPos := len(nums)
		if od.RealExitMS() > 0 {
			endPos = int(math.Ceil(float64(od.RealExitMS()-minTimeMS)/float64(gapMS))) + 1
			endPos = min(len(nums), endPos)
		}
		for i := startIdx; i < endPos; i++ {
			nums[i] += 1
		}
	}
	return nums, minTimeMS, maxTimeMS
}

func sortTfMap(intMap map[string]int) string {
	arr := make([]*core.StrInt64, 0, len(intMap))
	for k, v := range intMap {
		arr = append(arr, &core.StrInt64{
			Str: k, Int: int64(v),
		})
	}
	sort.Slice(arr, func(i, j int) bool {
		if arr[i].Int != arr[j].Int {
			return arr[i].Int > arr[j].Int
		}
		return arr[i].Str < arr[j].Str
	})
	tfArr := make([]string, len(arr))
	for i, v := range arr {
		tfArr[i] = v.Str
	}
	return strings.Join(tfArr, "/")
}
