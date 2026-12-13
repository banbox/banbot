package opt

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/banbox/banbot/orm/download"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/calendar/ohlcv"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
	"gonum.org/v1/gonum/floats"
)

// DumpEnterTagCumProfits exports an entry-tag cumulative-profit
// chart with the supplied runtime's display configuration.
func DumpEnterTagCumProfits(path string, odList []*ormo.InOutOrder, xNum int, deps *biz.RuntimeDeps) *errs.Error {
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
	err := report.DumpChart(path, title, labels, 5, nil, dsList)
	return err
}

// CalcGroupEndProfits calculates closed-order profit curves
// with the supplied runtime's display configuration.
func CalcGroupEndProfits(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *biz.RuntimeDeps) ([]string, []*report.ChartDs) {
	return calcGroupEndProfitsWithDeps(odList, genKey, xNum, NewReportDeps(deps))
}

func calcGroupEndProfitsWithDeps(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *ReportDeps) ([]string, []*report.ChartDs) {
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
	var res []*report.ChartDs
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
		res = append(res, &report.ChartDs{
			Label: tag,
			Data:  arr,
		})
	}
	return labels, res
}

// CalcGroupCumProfits calculates cumulative profit curves from
// one runtime's symbol catalog, storage owner, and display configuration.
func CalcGroupCumProfits(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *biz.RuntimeDeps) ([]string, []*report.ChartDs, *errs.Error) {
	return calcGroupCumProfitsWithDeps(odList, genKey, xNum, NewReportDeps(deps))
}

func calcGroupCumProfitsWithDeps(odList []*ormo.InOutOrder, genKey func(o *ormo.InOutOrder) string, xNum int, deps *ReportDeps) ([]string, []*report.ChartDs, *errs.Error) {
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
	tf := calendar.RoundSecsTF(max(unitSecs, 60))
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	startMS := utils2.AlignTfMSecs(minTimeMS, tfMSecs)
	endMS := utils2.AlignTfMSecs(maxTimeMS, tfMSecs) + tfMSecs
	var result []*report.ChartDs
	maxXNum := 0
	for _, key := range groupOrder {
		pairMap := groups[key]
		cumRets, err := calcCumCurveWithDeps(pairMap, startMS, endMS, tf, 0, deps)
		if err != nil {
			return nil, nil, err
		}
		maxXNum = max(maxXNum, len(cumRets))
		result = append(result, &report.ChartDs{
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
	if tfMSecs == dayMS && metrics.HasCalendarDays(cals) {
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
	_, bars, err := download.On(queries).GetOHLCV(exs, tf, startMS, queryEndMS, 0, false)
	return fillReportOHLCVLacks(bars, err, startMS, endMS, tfMSecs)
}

func fillReportOHLCVLacks(bars []*banexg.Kline, err *errs.Error, startMS, endMS, tfMSecs int64) ([]*banexg.Kline, []float64, *errs.Error) {
	if err != nil {
		return nil, nil, err
	}
	var closes []float64
	if len(bars) > 0 {
		bars, _ = ohlcv.FillOHLCVLacks(bars, startMS, endMS, tfMSecs)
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
	wallets := biz.InitFakeWallets(deps.bizRuntimeDeps())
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
	startMS, endMS, tfSecs, hitSlTp, pairOrders := scanReportOrders(odList, deps)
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
	if err = checkPairStatsConsistency(btRes, pairStats); err != nil {
		return nil, err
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
		prices, pricePoints := advanceBarPrices(pairStats, barStartMs)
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

// scanReportOrders returns the replay time span, the smallest timeframe seconds,
// the number of orders that hit SL/TP and the orders grouped by symbol id.
func scanReportOrders(odList []*ormo.InOutOrder, deps *ReportDeps) (startMS, endMS int64, tfSecs, hitSlTp int, pairOrders map[int32][]*ormo.InOutOrder) {
	startMS = odList[0].RealEnterMS()
	endMS = odList[0].RealExitMS()
	tfSecs = utils2.TFToSecs(odList[0].Timeframe)
	pairOrders = make(map[int32][]*ormo.InOutOrder)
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
	return
}

// checkPairStatsConsistency verifies every pair has equally long klines/returns
// and warns when the summed returns drift from the summed order profits.
func checkPairStatsConsistency(btRes *BTResult, pairStats []*PairStat) *errs.Error {
	numMap := make(map[int]int)
	failMap := make(map[string]float64)
	for _, sta := range pairStats {
		key := len(sta.KLines)
		if len(sta.Returns) != key {
			return errs.NewMsg(errs.CodeRunTime, "%s len(Klines) != len(Returns)", sta.Symbol)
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
		return errs.NewMsg(errs.CodeRunTime, "pairStats len not same: %v", numMap)
	}
	if len(failMap) > 0 {
		btRes.logger().Warn("Sum(Returns) and Sum(Profits) differs too much", zap.Any("pair pcts", failMap))
	}
	return nil
}

// advanceBarPrices moves each pair cursor to the bar starting at barStartMs and
// returns the close prices of the pairs that have such a bar.
func advanceBarPrices(pairStats []*PairStat, barStartMs int64) (map[int32]float64, []marketstate.PricePoint) {
	prices := make(map[int32]float64)
	var pricePoints []marketstate.PricePoint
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
				pricePoints = append(pricePoints, marketstate.PricePoint{Ins: sta.Instrument, Price: bar.Close})
			}
			break
		}
	}
	return prices, pricePoints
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

// CalcPairStats resolves symbols and series through one
// explicit runtime. It never consults the package-level ORM catalog.
func CalcPairStats(pairOrders map[int32][]*ormo.InOutOrder, startMS, endMS int64, tf string, deps *biz.RuntimeDeps) ([]*PairStat, *errs.Error) {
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
