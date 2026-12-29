package opt

import (
	"context"
	_ "embed"
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/banbox/banbot/strat/engine"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type BTResult struct {
	// SchemaVersion is the detail.json schema version (DetailSchemaVersion); 0 = a file written before versioning.
	SchemaVersion      int                    `json:"schema_version"`
	MaxOpenOrders      int                    `json:"maxOpenOrders"`
	MinReal            float64                `json:"minReal"`
	MaxReal            float64                `json:"maxReal"`         // Maximum Assets 最大资产
	MaxDrawDownPct     float64                `json:"maxDrawDownPct"`  // Maximum drawdown percentage 最大回撤百分比
	ShowDrawDownPct    float64                `json:"showDrawDownPct"` // Displays the maximum drawdown percentage 显示最大回撤百分比
	MaxDrawDownVal     float64                `json:"maxDrawDownVal"`  // Maximum drawdown percentage 最大回撤金额
	ShowDrawDownVal    float64                `json:"showDrawDownVal"` // Displays the maximum drawdown percentage 显示最大回撤金额
	MaxFundOccup       float64                `json:"maxFundOccup"`
	MaxOccupForPair    float64                `json:"maxOccupForPair"`
	BarNum             int                    `json:"barNum"`
	TimeNum            int                    `json:"timeNum"`
	OrderNum           int                    `json:"orderNum"`
	DelistExits        int                    `json:"delistExits"`        // orders force-closed at the last bar because the symbol's data ended early (exit tag delist)
	GapExits           int                    `json:"gapExits"`           // 051: orders force-closed because of a kline hole (exit tag data_gap)
	GapExitPnlShare    float64                `json:"gapExitPnlShare"`    // 071: sum|profit| of data_gap exits / sum|profit| of all orders
	DelistExitPnlShare float64                `json:"delistExitPnlShare"` // 071: same for delist exits
	lastTime           int64                  // 上次bar的时间戳
	lastPlotMS         int64                  // 上次资金曲线采样时间
	histOdOff          int                    // 计算已完成订单利润的偏移
	donePftLegal       float64                // 已完成订单利润
	Plots              *PlotData              `json:"plots"`
	EntLabels          []string               `json:"entLabels"`
	EntDatasets        []*report.ChartDs      `json:"entDatasets"`
	CreateMS           int64                  `json:"createMS"`
	StartMS            int64                  `json:"startMS"`
	EndMS              int64                  `json:"endMS"`
	PlotEvery          int                    `json:"plotEvery"`
	TotalInvest        float64                `json:"totalInvest"`
	OutDir             string                 `json:"outDir"`
	PairGrps           []*report.RowItem      `json:"pairGrps"`
	DateGrps           []*report.RowItem      `json:"dateGrps"`
	MonthGrps          []*report.RowItem      `json:"monthGrps,omitempty"` // calendar months, same order time as DateGrps
	EnterGrps          []*report.RowItem      `json:"enterGrps"`
	ExitGrps           []*report.RowItem      `json:"exitGrps"`
	ProfitGrps         []*report.RowItem      `json:"profitGrps"`
	MarketGrps         []*report.RowItem      `json:"marketGrps"` // contribution per market label
	AssetGrps          []*report.RowItem      `json:"assetGrps"`  // contribution per asset class
	SettleGrps         []*report.RowItem      `json:"settleGrps"` // contribution per settlement currency
	PolicyGrps         []*report.RowItem      `json:"policyGrps"` // contribution per policy (strategy)
	DrawDowns          []*core.TimeValueRange `json:"drawDowns"`
	TmpDrawDown        *core.TimeValueRange   `json:"-"`
	TotProfit          float64                `json:"totProfit"`
	TotCost            float64                `json:"totCost"`
	TotFee             float64                `json:"totFee"`
	TotProfitPct       float64                `json:"totProfitPct"`
	// ReturnUnavailable says why there is no return: TotalInvest is 0 because the funds never got a conversion rate
	// to the base currency. TotProfitPct is then 0 and means nothing.
	ReturnUnavailable string `json:"returnUnavailable,omitempty"`
	// investFXPriced: the funds are in another currency than the base one, valued at the start price, so the final
	// balance moves with their rate and need not equal investment plus profit.
	investFXPriced        bool
	TfHits                map[string]int `json:"tfHits"`
	WinRatePct            float64        `json:"winRatePct"`
	FinBalance            float64        `json:"finBalance"`
	FinWithdraw           float64        `json:"finWithdraw"`
	SharpeRatio           float64        `json:"sharpeRatio"`
	SortinoRatio          float64        `json:"sortinoRatio"`
	UlcerIndex            *float64       `json:"ulcerIndex"`
	UlcerPerformanceIndex *float64       `json:"ulcerPerformanceIndex"`
	UlcerSource           string         `json:"ulcerSource,omitempty"`
	// Bar-level mark-to-market metrics (metrics.IntrabarEquity): equity sampled at the end of every bar of the finest
	// bar timeframe of the run (EquitySamplingTF), open profit included. UpiIntrabar divides by max(ulcer, 0.5pp);
	// UpiFloorApplied says the floor was used. UpiDaily / MaxDrawDownDailyPct repeat UlcerPerformanceIndex /
	// MaxDrawDownPct (the daily-close UPI and the per-step drawdown), which keep their meaning.
	UpiIntrabar            *float64 `json:"upiIntrabar"`
	UlcerIntrabar          *float64 `json:"ulcerIntrabar"`
	MaxDrawDownIntrabarPct float64  `json:"maxDrawDownIntrabarPct"`
	EquitySamplingTF       string   `json:"equitySamplingTF,omitempty"`
	UpiFloorApplied        bool     `json:"upiFloorApplied"`
	UpiDaily               *float64 `json:"upiDaily"`
	// SteadyScore is the default quality score of a run (stats.CalcSteadyScore): how steadily the equity rises, in
	// [0, 1) for a profitable run and the negative log return for a losing one. It is measured on the bar-level
	// equity (thinned evenly to a bounded curve) with MaxDrawDownIntrabarPct as the drawdown, or on the plotted
	// equity with MaxDrawDownPct when no bar was observed. null when the curve is too short.
	SteadyScore         *float64 `json:"steadyScore"`
	MaxDrawDownDailyPct float64  `json:"maxDrawDownDailyPct"`
	// IntrabarPolicy is the bar-internal ambiguity ruling in effect (adverse | legacy; bt_compat is legacy) and
	// IntrabarAdverseTF the resolution of the adverse ruling: the period (bt_intrabar_adverse_tf), "bar" for the
	// whole bar, "" when the ruling is not in effect.
	IntrabarPolicy    string `json:"intrabarPolicy,omitempty"`
	IntrabarAdverseTF string `json:"intrabarAdverseTF,omitempty"`
	// AnnualDays is the annualisation factor (daily observations per year) of Sharpe / Sortino, AnnualFactor of the
	// calendars of the traded instruments: 365 for 24x7 markets, the trading days per year otherwise.
	AnnualDays float64 `json:"annualDays"`
	// AnnualDaysSource says where AnnualDays comes from: calendar, calendar_unresolved (an instrument's calendar
	// did not resolve and counted as always open), calendar_uncovered (no stored calendar covers the last year),
	// no_orders or no_bars; AnnualDays is 365 in the last four. Always written.
	AnnualDaysSource string `json:"annualDaysSource"`
	// TfScoreMisses lists the pairs whose K-line score was below min_tf_score at the last job load: dropped ones
	// got no job, kept_fixed_pool ones are named pairs of a single-timeframe policy that ran anyway. Each entry
	// has the policy, the threshold and the score of every candidate timeframe. Absent when no pair missed.
	TfScoreMisses []engine.TfScoreMiss `json:"tfScoreMisses,omitempty"`
	// FXUnavailable lists the settlement currencies without an FX rate to the base currency; the money totals
	// (TotProfit, TotFee, TotCost) exclude their orders, so a non-empty list marks the report as incomplete.
	FXUnavailable []string `json:"fxUnavailable"`
	// RejectCounts counts the orders the ledger refused, by typed reason code (below_lot, no_short, ...).
	RejectCounts map[string]int `json:"rejectCounts"`
	// EntryFunnel is the diagnostic funnel of the strategies' entries (closed main bars and warm-up bars delivered to
	// callbacks, Enter requests and the ones dropped or refused, reference lookups that found nothing): counts only,
	// never read by a decision. Absent in a file written before it existed.
	EntryFunnel *strat.EntryFunnel `json:"entryFunnel,omitempty"`
	// DistortionWarnings lists the suspected distortions of the result (DetectDistortions): each has code, severity
	// (high / medium / low), message, messageZh, detail and optionally suggest. [] when none; a file written before it
	// existed has no such key.
	DistortionWarnings []DistortionWarning `json:"distortionWarnings"`
	warnedCalendars    map[string]bool     // unresolved calendars already reported by setAnnualDays
	// ReportLang is the language of the chart pages ("zh-CN" or "en-US"); "" follows the runtime's show_lang_code.
	ReportLang string `json:"-"`
	// TagNames maps an entry tag, or "strategy:tag", to the name the chart legends show; nil follows report_tag_names.
	TagNames map[string]string    `json:"-"`
	obsCals  []*calendar.Calendar // calendars of the traded instruments: the Ulcer observation days
	// DailyUlcer holds DailyEquity (052: [UTC day end ms, equity], every day, never decimated) and the Ulcer state.
	metrics.DailyUlcer
	intrabar metrics.IntrabarEquity
	DetailExtras
	// StrategyEquity is the daily contribution of each strategy and market to dailyEquity (metrics.StrategyEquity):
	// absent in a file written before it existed.
	StrategyEquity *metrics.StrategyEquity `json:"strategyEquity,omitempty"`
	stratEq        *strategyEquityTracker
	stateMu        sync.Mutex // serialises the feed goroutine (logState/applyLiquidation) with Collect (status-dump timer)
	CalcDiff       float64    `json:"calcDiff"`
	Stability      float64    `json:"stability"`
	HitSlTp        int        `json:"hitSlTp"`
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
	// LiquidationResidual (liquidated runs only): what the order list implies the account holds after the forced close
	// (TotalInvest + the sum of the order profits) minus the 0 equity the contract records, i.e. totProfit is clamped to
	// -TotalInvest while the orders alone sum to totProfit + LiquidationResidual. Positive: the clamp is pessimistic (the
	// account kept value after the close); negative: the account went below zero and the clamp is optimistic.
	LiquidationResidual *float64 `json:"liquidationResidual,omitempty"`
	// FundShortage records failed margin top-ups and rejected / reduced entries; absent when there were none.
	FundShortage *acct.FundShortage `json:"fundShortage,omitempty"`
	runtimeDeps  *biz.RuntimeDeps
	reportDeps   *ReportDeps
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

// context is the cancellation context of the runtime the result was produced by (the unbound-Env fallback of
// rtenv.Env.Context for a result without one).
func (r *BTResult) context() context.Context {
	if r != nil && r.runtimeDeps != nil {
		return r.runtimeDeps.Context()
	}
	return new(rtenv.Env).Context()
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
		return deps.Config.DataDir()
	}
	return ""
}

func (r *BTResult) strategyDir() string {
	if deps := r.reportRuntimeDeps(); deps.Config != nil {
		return deps.Config.StrategyDir()
	}
	return ""
}

func (r *BTResult) strategyState() *engine.State {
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

func (r *BTResult) reportWallet() *acct.VenueBalances {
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
	var fees feeAccumulator
	for _, od := range orders {
		// money totals are base currency amounts; an order without an FX rate is flagged, not counted as 0
		rate, rateOK := orderBaseRate(conv, od)
		if !rateOK {
			fxMissing = addMissing(fxMissing, od.Currency())
			rate = 0
		}
		pft := od.Profit * rate
		absAll += math.Abs(pft)
		if od.ExitTag == "delist" { // ords.ExitTagDelist
			delistExits++
			absDelist += math.Abs(pft)
		}
		sumProfit += pft
		if od.ExitTag == "data_gap" { // ords.ExitTagDataGap
			gapExits++
			absGap += math.Abs(pft)
		}
		sumFee += od.Enter.FeeQuote * rate
		if od.Exit != nil {
			sumFee += od.Exit.FeeQuote * rate
		}
		fees.add(od, rate, func(ms int64) int32 { return ormo.TradingDate(rdeps.instrumentOf(od).Calendar(), ms, false) })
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
	r.FeeBreakdown = fees.result()
	r.obsCals = rdeps.orderCalendars(orders)
	r.setAnnualDays(rdeps, orders)
	if rdeps != nil && rdeps.Strategies != nil {
		r.TfScoreMisses = rdeps.Strategies.TfScoreReport().Misses
	}
	r.RejectCounts = r.rejectCounts(orders)
	if rdeps != nil && rdeps.Strategies != nil {
		f := rdeps.Strategies.EntryFunnel()
		r.EntryFunnel = &f
	}
	r.TotProfit = sumProfit
	r.TotCost = stats.NanInfTo(sumCost, 0)
	r.TotFee = sumFee
	r.setReturnPct()
	if r.Liquidated {
		// equity is 0 after the liquidation: the whole investment is lost
		r.clampLiquidatedProfit(sumProfit)
	}
	if r.MinReal > r.MaxReal {
		r.MinReal = r.MaxReal
	}
	r.DrawDowns = metrics.TopDrawdowns(r.DrawDowns, 10)
	// Calculate the maximum drawdown on the chart
	// 计算图表上的最大回撤
	ddRate, ddVal := stats.CalcDrawDown(r.Plots.Real, 0)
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
		if err := r.groupByDims(orders); err != nil {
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
	sharpe, sortino, err := metrics.CalcMeasuresByReal(r.Plots.Real, rangeSecs, "1d", metrics.FactorPeriods(r.AnnualDays), 0)
	if err != nil {
		return err
	} else {
		r.SharpeRatio, r.SortinoRatio = sharpe, sortino
	}
	r.collectUlcer()
	r.collectIntrabar()
	r.collectDistortion(orders, func(od *ormo.InOutOrder) float64 {
		rate, _ := orderBaseRate(conv, od)
		return rate
	})
	r.collectStrategyEquity()
	r.CalcDiff = r.calcDiff()
	if deps := r.reportRuntimeDeps(); deps != nil && deps.Config != nil && deps.Config.View().LegacyStability() {
		r.Stability = stats.CalcAssetStabilityScoreV09(r.Plots.Real, 0)
	} else {
		r.Stability = stats.CalcAssetStabilityScore(r.Plots.Real, 0)
	}
	return nil
}

// Score is the objective of an optimization trial and of the rolling picker: the Steady score
// (see stats.CalcSteadyScore). A losing run scores its (negative) total log return, an undefined score is 0.
func (r *BTResult) Score() float64 {
	if r.SteadyScore == nil {
		return 0
	}
	return stats.NanInfTo(*r.SteadyScore, 0)
}

/*
DelBigObjects 删除大对象引用，避免内存泄露
*/
func (r *BTResult) DelBigObjects() {
	grpList := [][]*report.RowItem{r.PairGrps, r.DateGrps, r.MonthGrps, r.EnterGrps, r.ExitGrps, r.ProfitGrps, r.MarketGrps, r.AssetGrps, r.SettleGrps, r.PolicyGrps}
	for _, gp := range grpList {
		for _, p := range gp {
			p.Orders = nil
			p.Durations = nil
		}
	}
}

// normalizeDetailShape turns the nil lists and maps of the always-present detail.json fields into empty ones, so
// the file has a stable shape ([] and {} instead of null or a missing key).
func (r *BTResult) normalizeDetailShape() {
	grps := []*[]*report.RowItem{&r.PairGrps, &r.DateGrps, &r.MonthGrps, &r.EnterGrps, &r.ExitGrps, &r.ProfitGrps,
		&r.MarketGrps, &r.AssetGrps, &r.SettleGrps, &r.PolicyGrps}
	for _, list := range grps {
		if *list == nil {
			*list = []*report.RowItem{}
		}
		for _, row := range *list {
			if row != nil && row.FXUnavailable == nil {
				row.FXUnavailable = []string{}
			}
		}
	}
	if r.DrawDowns == nil {
		r.DrawDowns = []*core.TimeValueRange{}
	}
	if r.EntLabels == nil {
		r.EntLabels = []string{}
	}
	if r.EntDatasets == nil {
		r.EntDatasets = []*report.ChartDs{}
	}
	if r.DistortionWarnings == nil {
		r.DistortionWarnings = []DistortionWarning{}
	}
	if r.TfHits == nil {
		r.TfHits = map[string]int{}
	}
	if r.FXUnavailable == nil {
		r.FXUnavailable = []string{}
	}
	if r.RejectCounts == nil {
		r.RejectCounts = map[string]int{}
	}
	r.DetailExtras.normalize()
	if r.AnnualReturnMethod == "" {
		// never collected, or read from a file written before the field existed: derive it from what is there
		r.setAnnualReturn(r.AnnualDays)
	}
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

/*
DumpEnterTagCumProfits

export line chart of cumulative profit based on entry tag statistics

按入场信号统计累计利润导出折线图
*/

/*
CalcGroupEndProfits

calculate cumulative profit curve data for orders (directly using profit accumulation when closing positions)

生成订单累计利润曲线数据（直接使用平仓时利润累加）
*/

/*
CalcGroupCumProfits

calculate cumulative profit curve data for orders (obtain K-line and calculate real-time cumulative profit for open positions)

生成订单累计利润曲线数据（获取K线，计算实时持仓累计利润）
*/

// setAnnualDays sets AnnualDays and AnnualDaysSource from the calendars of the traded instruments, and warns once
// per unresolved calendar that the factor rests on a guess.
func (r *BTResult) setAnnualDays(rdeps *ReportDeps, orders []*ormo.InOutOrder) {
	factor, covered := calendar.DaysPerYear(r.EndMS, r.obsCals...)
	r.AnnualDays = factor
	unresolved := rdeps.unresolvedCalendars(orders)
	switch {
	case r.BarNum == 0:
		r.AnnualDaysSource = AnnualSourceNoBars
	case len(orders) == 0:
		r.AnnualDaysSource = AnnualSourceNoOrders
	case len(unresolved) > 0:
		r.AnnualDaysSource = AnnualSourceUnresolved
	case !covered:
		r.AnnualDaysSource = AnnualSourceUncovered
	default:
		r.AnnualDaysSource = AnnualSourceCalendar
	}
	for _, key := range unresolved {
		if r.warnedCalendars == nil {
			r.warnedCalendars = map[string]bool{}
		}
		if !r.warnedCalendars[key] {
			r.warnedCalendars[key] = true
			log.Warn("calendar did not resolve: the instrument counts as always open and annualDays may be 365 (detail.json annualDaysSource)",
				zap.String("calendar", key))
		}
	}
}

// returnNoInvestment is the ReturnUnavailable reason of a run whose funds have no rate to the base currency.
const returnNoInvestment = "investment_unpriced"

// setReturnPct sets the return of TotProfit on the investment, or why there is none.
func (r *BTResult) setReturnPct() {
	if !(r.TotalInvest > 0) {
		r.TotProfitPct, r.ReturnUnavailable = 0, returnNoInvestment
		return
	}
	r.TotProfitPct, r.ReturnUnavailable = r.TotProfit*100/r.TotalInvest, ""
}

// calcDiff is the relative gap between the investment and final balance less profit; 0 without an investment or
// when the funds' own exchange rate moves the balance.
func (r *BTResult) calcDiff() float64 {
	if !(r.TotalInvest > 0) || r.investFXPriced {
		return 0
	}
	return math.Abs((r.FinBalance-r.TotProfit)/r.TotalInvest - 1)
}

// clampLiquidatedProfit applies the liquidation contract to the totals (profit -TotalInvest, -100%) and records the
// residual of the order list, orderSum being the sum of the order profits.
func (r *BTResult) clampLiquidatedProfit(orderSum float64) {
	residual := r.TotalInvest + orderSum
	if !(r.TotalInvest > 0) {
		return
	}
	r.LiquidationResidual = &residual
	r.TotProfit = -r.TotalInvest
	r.TotProfitPct = -100
}
