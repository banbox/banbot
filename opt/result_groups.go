package opt

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// calcMeasureByOrdersFn replaces the per-group Sharpe/Sortino calculation (test hook).
var calcMeasureByOrdersFn func([]*ormo.InOutOrder, *ReportDeps) (float64, float64, *errs.Error)

func (r *BTResult) textMetrics(orders []*ormo.InOutOrder) string {
	slices.SortFunc(orders, func(a, b *ormo.InOutOrder) int {
		if order := cmp.Compare(a.Profit, b.Profit); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return r.summary(orders).Table()
}

// summary is the plain-value input of the metrics table; orders are sorted by profit ascending.
func (r *BTResult) summary(orders []*ormo.InOutOrder) report.Summary {
	sum := report.Summary{
		From: r.dateStr(r.StartMS, ""), To: r.dateStr(r.EndMS, ""),
		MaxOpenOrders: r.MaxOpenOrders, Orders: len(orders), BarNum: r.BarNum,
		TotalInvest: r.TotalInvest, FinBalance: r.FinBalance, FinWithdraw: r.FinWithdraw,
		TotProfit: r.TotProfit, TotProfitPct: r.TotProfitPct, TotFee: r.TotFee, TotCost: r.TotCost,
		MaxReal: r.MaxReal, MinReal: r.MinReal,
		ShowDrawDownPct: r.ShowDrawDownPct, MaxDrawDownPct: r.MaxDrawDownPct,
		ShowDrawDownVal: r.ShowDrawDownVal, MaxDrawDownVal: r.MaxDrawDownVal,
		MaxFundOccup: r.MaxFundOccup, MaxOccupForPair: r.MaxOccupForPair,
		TfHits: r.TfHits, WinRatePct: r.WinRatePct, Sharpe: r.SharpeRatio, Sortino: r.SortinoRatio,
		UlcerIndex: r.UlcerIndex, UlcerPerformance: r.UlcerPerformanceIndex, Steady: r.SteadyScore,
		Liquidated: r.Liquidated, LiquidatedSymbol: r.LiquidatedSymbol,
		AnnualDays: r.AnnualDays, AnnualReturnPct: r.AnnualReturnPct, AnnualReturnDays: r.AnnualReturnDays,
		AnnualReturnReason: r.AnnualReturnReason, FXUnavailable: r.FXUnavailable, RejectCounts: r.RejectCounts,
		ReturnUnavailable: r.ReturnUnavailable,
	}
	if short := r.FundShortage; short != nil {
		sum.FundShortage = fmt.Sprintf("%d / %d", short.EntryRejects, short.EntryReduced)
	}
	if r.Liquidated {
		sum.LiquidatedAt = r.dateStr(r.LiquidatedAtMS, "")
	}
	if len(orders) > 0 {
		worst, best := orders[0], orders[len(orders)-1]
		sum.Worst = &report.OrderExtreme{Profit: worst.Profit, Rate: worst.ProfitRate}
		sum.Best = &report.OrderExtreme{Profit: best.Profit, Rate: best.ProfitRate}
	}
	return sum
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
	return report.PrintGroups(r.PairGrps, "Pair", true, nil, nil)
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
	return report.PrintGroups(r.EnterGrps, "Enter Tag", true, nil, nil)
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
	return report.PrintGroups(r.ExitGrps, "Exit Tag", true, nil, nil)
}

func textDrawdowns(r *BTResult) string {
	rows := make([]report.DrawdownRow, 0, len(r.DrawDowns))
	for _, dd := range r.DrawDowns {
		rows = append(rows, report.DrawdownRow{StartMS: dd.StartMS, StopMS: dd.StopMS, StartValue: dd.StartValue, StopValue: dd.StopValue, Change: dd.ValueChg})
	}
	return report.DrawdownTable(rows, r.dateStr)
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
	res := stats.KMeansVals(rates, clsNum)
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
	return report.PrintGroups(r.ProfitGrps, "Profit Range", false, []string{"Enter Tags", "Exit Tags"}, makeEnterExits)
}

func (r *BTResult) groupByDates(orders []*ormo.InOutOrder) {
	units := []string{"1Y", "1Q", "1M", "1w", "1d", "6h", "1h"}
	// A group is the period an order's profit is realised in: its exit time. bt_legacy_date_groups / bt_compat: v0.9
	// keep v0.9.x's entry time.
	legacy := false
	if deps := r.reportRuntimeDeps(); deps != nil && deps.Config != nil {
		legacy = deps.Config.View().LegacyDateGroups()
	}
	groupMS := func(od *ormo.InOutOrder) int64 {
		if legacy {
			return od.RealEnterMS()
		}
		return od.RealExitMS()
	}
	startMS, endMS := groupMS(orders[0]), groupMS(orders[0])
	for _, od := range orders {
		startMS, endMS = min(startMS, groupMS(od)), max(endMS, groupMS(od))
	}
	var bestTF string
	var bestTFSecs int
	var bestScore float64
	// Find the optimal granularity for grouping
	// 查找分组的最佳粒度
	for _, tf := range units {
		tfSecs := utils2.TFToSecs(tf)
		grpNum := float64(endMS-startMS) / 1000 / float64(tfSecs)
		numPerGp := float64(len(orders)) / grpNum
		score1 := stats.NearScore(grpNum, 18, 2)
		score2 := stats.NearScore(min(numPerGp, 60), 40, 1)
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
	// Periods are UTC (the legacy switch keeps v0.9.x's display-timezone labels).
	stamp := func(ms int64, format string) string {
		if legacy {
			return r.dateStr(ms, format)
		}
		return btime.MSToTime(ms).UTC().Format(format)
	}
	groups, _ := groupItemsWithDeps(orders, false, func(od *ormo.InOutOrder, i int) string {
		entMS := groupMS(od)
		if tfUnit == 'Y' {
			return stamp(entMS, "2006")
		} else if tfUnit == 'Q' && !legacy {
			// calendar quarter, labelled by its first month (the fixed 90-day buckets of v0.9 drift off it)
			at := btime.MSToTime(entMS).UTC()
			return fmt.Sprintf("%04d-%02d", at.Year(), (int(at.Month())-1)/3*3+1)
		} else if tfUnit == 'Q' {
			enterMS := utils2.AlignTfMSecs(entMS, int64(bestTFSecs*1000))
			return stamp(enterMS, "2006-01")
		} else if tfUnit == 'M' {
			return stamp(entMS, "2006-01")
		} else if tfUnit == 'd' && bestTFSecs == utils2.TFToSecs("1d") {
			// the trading day of the order's instrument, not the UTC day
			date := ormo.TradingDate(r.reportRuntimeDeps().instrumentOf(od).Calendar(), entMS, false)
			return fmt.Sprintf("%04d-%02d-%02d", date/10000, date/100%100, date%100)
		} else if tfUnit == 'd' || tfUnit == 'w' {
			enterMS := utils2.AlignTfMSecs(entMS, int64(bestTFSecs*1000))
			return stamp(enterMS, "2006-01-02")
		} else {
			return stamp(entMS, "2006-01-02 15")
		}
	}, r.reportRuntimeDeps())
	sort.Slice(groups, func(i, j int) bool {
		return groups[i].Title < groups[j].Title
	})
	r.DateGrps = groups
	// The month table is grouped order by order: DateGrps rows (weeks, quarters) cannot be re-bucketed into months.
	months, _ := groupItemsWithDeps(orders, false, func(od *ormo.InOutOrder, i int) string {
		return stamp(groupMS(od), "2006-01")
	}, r.reportRuntimeDeps())
	sort.Slice(months, func(i, j int) bool {
		return months[i].Title < months[j].Title
	})
	r.MonthGrps = months
}

func textGroupDays(r *BTResult) string {
	return report.PrintGroups(r.DateGrps, "Date", false, []string{"Enter Tags", "Exit Tags"}, makeEnterExits)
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
	// sorted keys: the report text is reproducible run to run
	for _, k := range slices.Sorted(maps.Keys(enters)) {
		entList = append(entList, fmt.Sprintf("%s/%v", k, enters[k]))
	}
	for _, k := range slices.Sorted(maps.Keys(exits)) {
		exitList = append(exitList, fmt.Sprintf("%s/%v", k, exits[k]))
	}
	return []string{
		strings.Join(entList, " "),
		strings.Join(exitList, " "),
	}
}

// groupItemsWithDeps calculates report groups from one report dependency owner.
func groupItemsWithDeps(orders []*ormo.InOutOrder, measure bool, getTag func(od *ormo.InOutOrder, i int) string, deps *ReportDeps) ([]*report.RowItem, *errs.Error) {
	if len(orders) == 0 {
		return nil, nil
	}
	groups := make(map[string]*report.RowItem)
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
			sta = &report.RowItem{
				Title: tag,
				RowPart: report.RowPart{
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
				sharpe, sortino, err = metrics.MeasuresByCurve(curve, factor)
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
				gp.UlcerIndex, gp.UlcerPerformanceIndex, _ = stats.CalcUlcerPerformance(append([]float64{stake}, curve...), years, 0)
				gp.UlcerSource = "daily_order_equity"
			}
		}
	}
	return colls.ValsOfMap(groups), nil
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
		price := deps.Market.Prices.GetCcyPriceAt(nowMS, key, "", marketstate.PriceExpireMS)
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
		Curve: cumRets, Stake: initStake, Years: float64(endMS-startMS) / (stats.UlcerYearDays * 86400000),
		Factor: metrics.AnnualFactor(endMS, deps.orderCalendars(ods)...), FXMissing: fxMissing,
	}, nil
}
