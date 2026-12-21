package opt

import (
	"slices"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/strat/engine"
	banutils "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type PlotData struct {
	Labels        []string          `json:"labels"`
	OdNum         []int             `json:"odNum"`
	JobNum        []int             `json:"jobNum"`
	Real          []float64         `json:"real"`
	Available     []float64         `json:"available"`
	Profit        []float64         `json:"profit"`
	UnrealizedPOL []float64         `json:"unrealizedPOL"`
	WithDraw      []float64         `json:"withDraw"`
	More          []*report.ChartDs `json:"more"`
	tmpOdNum      int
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
		price := deps.Market.Prices.GetCcyPriceAt(nowMS, quote, "", marketstate.PriceExpireMS)
		if price >= 0 {
			total += price * order.Profit
		}
	}
	return total
}

// recordUlcer feeds the daily Ulcer recorder (daily UTC closes, collected before chart decimation).
func (r *BTResult) recordUlcer(timeMS int64, equity float64) {
	r.Record(timeMS, equity, r.StartMS, r.TotalInvest)
}

// calendarUlcer is the Ulcer accumulator on the observation days of the traded portfolio.
func (r *BTResult) calendarUlcer() stats.UlcerAccumulator {
	return r.CalendarAccumulator(r.obsCals, r.Liquidated)
}

// applyLiquidation turns the state after a liquidation into the reported result: equity 0 from the liquidation to the
// end of the run window (plot samples, daily equity, drawdown, min assets), so the ratios are not computed on a
// shorter, more flattering window. The caller has already closed the positions.
func (r *BTResult) applyLiquidation(wallets *acct.VenueBalances, atMS int64, symbol, reason, cause string) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	r.Liquidated, r.LiquidatedAtMS, r.LiquidatedSymbol, r.LiquidatedReason = true, atMS, symbol, reason
	r.LiquidatedCause = cause
	r.ClampForLiquidation()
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
	if index, performance, ok := r.Summary(r.StartMS, r.EndMS, r.obsCals, r.Liquidated); ok {
		r.UlcerIndex, r.UlcerPerformanceIndex = index, performance
		r.UlcerSource = "daily_equity"
	}
	r.DailyReturns = r.ObservationReturns(r.obsCals)
	r.setAnnualReturn(r.AnnualDays)
}

// observeIntrabar takes the bar-level equity (see metrics.IntrabarEquity) ahead of a bar being fed.
func (r *BTResult) observeIntrabar(evt *orm.DataSeries, endMS int64) {
	tfMS := int64(banutils.TFToSecs(evt.TimeFrame)) * 1000
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	r.intrabar.Observe(endMS, evt.TimeFrame, tfMS, r.TotalInvest, func() float64 {
		if wallets := r.reportWallet(); wallets != nil {
			return r.equityNow(wallets)
		}
		return 0
	})
}

// collectIntrabar fills the bar-level metrics and the aliases of the daily ones.
func (r *BTResult) collectIntrabar() {
	r.UpiDaily, r.MaxDrawDownDailyPct = r.UlcerPerformanceIndex, r.MaxDrawDownPct
	r.SteadyScore = nil
	if score, ok := stats.CalcSteadyScoreWith(r.Plots.Real, min(max(r.MaxDrawDownPct, 0), 100)/100); ok {
		r.SteadyScore = &score
	}
	wallets := r.reportWallet()
	if wallets == nil {
		return
	}
	final := r.equityNow(wallets)
	if r.Liquidated {
		final = 0
	}
	years := float64(r.EndMS-r.StartMS) / (stats.UlcerYearDays * 86400000)
	sum, ok := r.intrabar.Summary(final, years)
	if !ok {
		return
	}
	r.UlcerIntrabar, r.UpiIntrabar, r.UpiFloorApplied = sum.Ulcer, sum.UPI, sum.Floored
	if sum.Steady != nil {
		r.SteadyScore = sum.Steady
	}
	r.MaxDrawDownIntrabarPct, r.EquitySamplingTF = sum.MaxDDPct, sum.TF
	if r.Liquidated {
		r.MaxDrawDownIntrabarPct = 100
	}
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
// by default the balance plus the open orders' profit read now (VenueBalances.EquityWithOrders, the same value the
// bankruptcy check uses; bt_fresh_equity: false keeps the cache).
func (r *BTResult) equityNow(wallets *acct.VenueBalances) float64 {
	if !r.freshEquity() {
		return wallets.TotalLegal(nil, true)
	}
	deps := r.reportRuntimeDeps()
	if deps.Orders == nil {
		return wallets.TotalLegal(nil, true)
	}
	if deps.Config != nil && deps.Config.View().LegacyOpenEquity() {
		return r.legacyOpenEquity(wallets, deps)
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

// legacyOpenEquity is the v0.9.x curve value (bt_legacy_open_equity): the balance without unrealized profit plus the
// profit of every open order. The balance has already paid the entry fees and each order's profit is net of its
// entry fee again, so the curve sits below the ledger value by the open orders' entry fees. Only a contract market is
// valued this way, a spot account is its wallet value.
func (r *BTResult) legacyOpenEquity(wallets *acct.VenueBalances, deps *ReportDeps) float64 {
	equity := wallets.TotalLegal(nil, false)
	if !wallets.ContractMarket() {
		return equity
	}
	openOds, lock := deps.Orders.GetOpenODs(r.reportAccount())
	lock.Lock()
	defer lock.Unlock()
	for _, od := range openOds {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			equity += od.Profit
		}
	}
	return equity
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
	r.logStrategyEquity(timeMS)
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

func (r *BTResult) logPlot(wallets *acct.VenueBalances, timeMS int64, odNum int, totalLegal float64) {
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
			if engine.Of(j).CheckMS()+j.Env.TFMSecs >= timeMS {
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
