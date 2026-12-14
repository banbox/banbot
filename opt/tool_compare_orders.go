package opt

import (
	"encoding/csv"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/biz/dataio"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// CompareOrdersOptions describes one comparison without relying on process
// configuration.
type CompareOrdersOptions struct {
	Backtest   string
	BotName    string
	Account    string
	AmountRate float64
	SkipUnhit  bool
}

// CompareOrdersDeps are the owned dependencies of one comparison command.
// Identity is read from the stored SID in the backtest file by the entry
// boundary before its runtime is constructed.
type CompareOrdersDeps struct {
	Runtime  *biz.RuntimeDeps
	Identity *orm.Instrument
	Logger   *zap.Logger
}

// ReadBacktestOrderSID returns the stored symbol identity of the first
// backtest order. The caller must resolve this SID through its own storage.
func ReadBacktestOrderSID(path string) (int32, *errs.Error) {
	orders, _, _, _, err := readBackTestOrders(path)
	if err != nil {
		return 0, errs.New(errs.CodeIOReadFail, err)
	}
	if len(orders) == 0 || orders[0] == nil || orders[0].IOrder == nil || orders[0].Sid == 0 {
		return 0, errs.NewMsg(errs.CodeParamInvalid, "no backtest order symbol SID found")
	}
	return int32(orders[0].Sid), nil
}

// CompareExgBTOrders compares downloaded exchange orders with
// a backtest using only one explicit runtime and its resolved identity.
func CompareExgBTOrders(options CompareOrdersOptions, deps CompareOrdersDeps) error {
	return compareExgBTOrders(options, deps)
}

func compareExgBTOrders(options CompareOrdersOptions, deps CompareOrdersDeps) error {
	if options.Account == "" || options.Backtest == "" || options.BotName == "" {
		return errors.New("`exg-path/account` `bt-path` bot-name is required")
	}
	reportDeps, exgName, rtErr := resolveCompareRuntime(deps)
	if rtErr != nil {
		return rtErr
	}
	logger := deps.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	btOrders, pairNums, startMS, endMS, err_ := readBackTestOrders(options.Backtest)
	if err_ != nil {
		return err_
	}
	if len(btOrders) == 0 {
		return errors.New("no batcktest orders found")
	}
	outDir := filepath.Join(deps.Runtime.Config.DataDir(), "exgOrders")
	exgOrders, err := loadExgOrders(deps.Runtime, options.Account, exgName, exgmarket.MarketTypeOf(deps.Identity.Kind, deps.Identity.Inverse), startMS, endMS, pairNums)
	if err != nil {
		return err
	}
	if len(exgOrders) == 0 {
		return errors.New("no exchange orders to compare")
	}
	logger.Info("loaded exchange orders", zap.Int("num", len(exgOrders)))
	pairExgOds := buildExgOrders(exgOrders, options.BotName)
	exgOdList := make([]*ormo.InOutOrder, 0)
	for _, odList := range pairExgOds {
		exgOdList = append(exgOdList, odList...)
	}
	outPath := fmt.Sprintf("%s/cmp_orders.csv", outDir)
	file, err_ := os.Create(outPath)
	if err_ != nil {
		return err_
	}
	defer file.Close()
	writer := csv.NewWriter(file)
	defer writer.Flush()
	heads := []string{"tag", "symbol", "timeFrame", "dirt", "entAt", "exitAt", "entPrice", "exitPrice", "Amount",
		"Fee", "Profit", "entDelay", "exitDelay", "priceDiff %", "amtDiff %", "feeDiff %",
		"profitDiff %", "profitDf", "reason"}
	if err_ = writer.Write(heads); err_ != nil {
		return err_
	}
	dateLoc := reportDeps.dateStr
	for _, iod := range btOrders {
		exgOds, _ := pairExgOds[iod.Symbol]
		if options.SkipUnhit && len(exgOds) == 0 {
			continue
		}
		matOd := matchExgOrder(iod, exgOds, options.AmountRate)
		var row []string
		if matOd == nil {
			row = btOnlyCompareRow(iod, dateLoc)
		} else {
			unMatches := make([]*ormo.InOutOrder, 0, len(exgOds))
			for _, exod := range exgOds {
				if exod == matOd {
					continue
				}
				unMatches = append(unMatches, exod)
			}
			pairExgOds[iod.Symbol] = unMatches
			row = matchedCompareRow(iod, matOd, dateLoc)
		}
		if err_ = writer.Write(row); err_ != nil {
			logger.Error("writer csv fail", zap.Error(err_))
		}
	}
	// append unmatch exchange orders
	for _, odList := range pairExgOds {
		for _, iod := range odList {
			if err_ = writer.Write(exgOnlyCompareRow(iod, dateLoc)); err_ != nil {
				logger.Error("writer csv fail", zap.Error(err_))
			}
		}
	}
	logger.Info("dump compare result", zap.String("at", outPath))
	// write raw exchange orders
	outPath = fmt.Sprintf("%s/exg_orders_raw.csv", outDir)
	err = fsx.WriteCsvFile(outPath, rawExgOrderRows(exgOrders), false)
	if err != nil {
		return err
	}
	logger.Info("dump exchange raw orders", zap.String("at", outPath))
	outPath = fmt.Sprintf("%s/exg_orders.csv", outDir)
	logger.Info("dump exchange orders", zap.String("at", outPath))
	return dumpOrdersCSV(exgOdList, outPath, reportDeps)
}

// resolveCompareRuntime validates the comparison dependencies and returns the
// report deps plus the trading venue id of the stored back-test symbol's market.
func resolveCompareRuntime(deps CompareOrdersDeps) (*ReportDeps, string, error) {
	if deps.Identity == nil || deps.Identity.Scope == "" || deps.Identity.Kind == "" {
		return nil, "", errs.NewMsg(core.ErrBadConfig, "stored backtest symbol identity is required")
	}
	if deps.Runtime.Config == nil || deps.Runtime.Config.DataDir() == "" || deps.Runtime.Markets.Len() == 0 || deps.Runtime.Core == nil {
		return nil, "", errs.NewMsg(core.ErrBadConfig, "comparison runtime dependencies are required")
	}
	reportDeps := NewReportDeps(deps.Runtime)
	// the orders are compared on the trading venue of the market the stored back-test symbol belongs to
	market := reportDeps.marketOf(deps.Identity)
	if market == nil || !deps.Runtime.Symbols.InMarket(deps.Identity, market) {
		return nil, "", errs.NewMsg(core.ErrBadConfig, "comparison runtime identity does not match stored backtest symbol")
	}
	if _, tradeErr := market.TradeExchange(); tradeErr != nil {
		return nil, "", tradeErr
	}
	return reportDeps, market.TradeVenueID(), nil
}

// matchExgOrder finds the exchange order matching a backtest order: same side,
// entry within one timeframe and filled amount within amtRate. Among several
// candidates the one whose exit is closest wins.
func matchExgOrder(iod *ormo.InOutOrder, exgOds []*ormo.InOutOrder, amtRate float64) *ormo.InOutOrder {
	tfMSecs := int64(utils2.TFToSecs(iod.Timeframe) * 1000)
	tfMSecsFlt := float64(tfMSecs)
	entFixMS := utils2.AlignTfMSecs(iod.RealEnterMS(), tfMSecs)
	// Find out if there are matching exchange orders
	// 查找是否有匹配的交易所订单
	var matches []*ormo.InOutOrder
	for _, exod := range exgOds {
		if exod.Short == iod.Short && math.Abs(float64(exod.RealEnterMS()-entFixMS)) < tfMSecsFlt {
			amtRate2 := exod.Enter.Filled / iod.Enter.Filled
			if math.Abs(amtRate2-1) <= amtRate {
				matches = append(matches, exod)
			}
		}
	}
	if len(matches) > 1 {
		slices.SortFunc(matches, func(a, b *ormo.InOutOrder) int {
			diffA := math.Abs(float64(a.RealExitMS()-iod.RealExitMS()) / 1000)
			diffB := math.Abs(float64(b.RealExitMS()-iod.RealExitMS()) / 1000)
			return int(diffA - diffB)
		})
	}
	if len(matches) > 0 {
		return matches[0]
	}
	return nil
}

func compareDirt(od *ormo.InOutOrder) string {
	if od.Short {
		return "short"
	}
	return "long"
}

// btOnlyCompareRow renders a backtest order that has no exchange counterpart.
func btOnlyCompareRow(iod *ormo.InOutOrder, dateLoc func(int64, string) string) []string {
	// There is no corresponding record for backtesting orders
	// 回测订单没有对应记录
	entMSStr := dateLoc(iod.RealEnterMS(), "")
	exitMSStr := dateLoc(iod.RealExitMS(), "")
	entPriceStr := strconv.FormatFloat(iod.Enter.Price, 'f', 6, 64)
	amtStr := strconv.FormatFloat(iod.Enter.Filled+iod.Exit.Filled, 'f', 6, 64)
	feeStr := strconv.FormatFloat(iod.Enter.FeeQuote+iod.Exit.FeeQuote, 'f', 6, 64)
	exitPriceStr := strconv.FormatFloat(iod.Exit.Price, 'f', 6, 64)
	profitStr := strconv.FormatFloat(iod.Profit, 'f', 6, 64)
	return []string{"bt", iod.Symbol, iod.Timeframe, compareDirt(iod), entMSStr, exitMSStr, entPriceStr,
		exitPriceStr, amtStr, feeStr, profitStr, "0", "0", "", "", "", "", "", ""}
}

// matchedCompareRow renders a backtest order together with its matched exchange order.
func matchedCompareRow(iod, matOd *ormo.InOutOrder, dateLoc func(int64, string) string) []string {
	tfMSecsFlt := float64(int64(utils2.TFToSecs(iod.Timeframe) * 1000))
	if matOd.Exit == nil {
		matOd.Exit = &ormo.ExOrder{}
	}
	entMSStr := dateLoc(matOd.RealEnterMS(), "")
	exitMSStr := dateLoc(matOd.RealExitMS(), "")
	entPriceStr := strconv.FormatFloat(matOd.Enter.Average, 'f', 6, 64)
	amtStr := strconv.FormatFloat(matOd.Enter.Filled+matOd.Exit.Filled, 'f', 6, 64)
	feeStr := strconv.FormatFloat(matOd.Enter.FeeQuote+matOd.Exit.FeeQuote, 'f', 6, 64)
	profitStr := strconv.FormatFloat(matOd.Profit, 'f', 6, 64)
	exitPriceStr := strconv.FormatFloat(matOd.Exit.Average, 'f', 6, 64)
	entDelay := matOd.RealEnterMS() - iod.RealEnterMS()
	exitDelay := matOd.RealExitMS() - iod.RealExitMS()
	entDelayStr := strconv.FormatInt(entDelay/1000, 10)
	exitDelayStr := strconv.FormatInt(exitDelay/1000, 10)
	priceDf := (matOd.Enter.Average - iod.Enter.Average) - (matOd.Exit.Average - iod.Exit.Average)
	priceDiff := strconv.FormatFloat(priceDf*100/iod.Enter.Average, 'f', 1, 64)
	amtDf := (matOd.Enter.Filled - iod.Enter.Filled) - (matOd.Exit.Filled - iod.Exit.Filled)
	amountDiff := strconv.FormatFloat(amtDf*100/iod.Enter.Filled, 'f', 1, 64)
	feeDf := (matOd.Enter.FeeQuote - iod.Enter.FeeQuote) + (matOd.Exit.FeeQuote - iod.Exit.FeeQuote)
	feeDiff := strconv.FormatFloat(feeDf*50/iod.Enter.FeeQuote, 'f', 1, 64)
	profitDf := matOd.Profit - iod.Profit
	profitDfPct := profitDf * 100 / iod.Profit
	profitDiff := strconv.FormatFloat(profitDfPct, 'f', 1, 64)
	profitDfStr := strconv.FormatFloat(profitDf, 'f', 6, 64)
	reason := "OK"
	if math.Abs(float64(entDelay)) < tfMSecsFlt && math.Abs(float64(exitDelay)) < tfMSecsFlt {
		// The time of entry and exit is matched
		// 入场和出场的时间匹配
		if math.Abs(profitDfPct) < 20 {
			reason = "OK"
		} else {
			reason = "Slop"
		}
	} else {
		reason = "Wrong"
	}
	return []string{"same", iod.Symbol, iod.Timeframe, compareDirt(iod), entMSStr, exitMSStr, entPriceStr,
		exitPriceStr, amtStr, feeStr, profitStr, entDelayStr, exitDelayStr, priceDiff, amountDiff,
		feeDiff, profitDiff, profitDfStr, reason}
}

// exgOnlyCompareRow renders an exchange order that matched no backtest order.
func exgOnlyCompareRow(iod *ormo.InOutOrder, dateLoc func(int64, string) string) []string {
	if iod.Exit == nil {
		iod.Exit = &ormo.ExOrder{}
	}
	entMSStr := dateLoc(iod.RealEnterMS(), "")
	exitMSStr := dateLoc(iod.RealExitMS(), "")
	entPriceStr := strconv.FormatFloat(iod.Enter.Average, 'f', 6, 64)
	amtStr := strconv.FormatFloat(iod.Enter.Filled+iod.Exit.Filled, 'f', 6, 64)
	feeStr := strconv.FormatFloat(iod.Enter.FeeQuote+iod.Exit.FeeQuote, 'f', 6, 64)
	profitStr := strconv.FormatFloat(iod.Profit, 'f', 6, 64)
	exitPriceStr := strconv.FormatFloat(iod.Exit.Average, 'f', 6, 64)
	return []string{"exg", iod.Symbol, iod.Timeframe, compareDirt(iod), entMSStr, exitMSStr, entPriceStr,
		exitPriceStr, amtStr, feeStr, profitStr, "0", "0", "", "", "", "", "", ""}
}

// rawExgOrderRows renders the downloaded exchange orders as raw csv rows (header first).
func rawExgOrderRows(exgOrders []*banexg.Order) [][]string {
	rows := make([][]string, 0, len(exgOrders)+1)
	rows = append(rows, []string{"symbol", "orderId", "dateTime", "status", "type", "timeInForce", "pos", "side",
		"price", "average", "amount", "filled", "cost", "reduceOnly", "fee"})
	for _, od := range exgOrders {
		price := strconv.FormatFloat(od.Price, 'f', -1, 64)
		average := strconv.FormatFloat(od.Average, 'f', -1, 64)
		amount := strconv.FormatFloat(od.Amount, 'f', -1, 64)
		filled := strconv.FormatFloat(od.Filled, 'f', -1, 64)
		cost := strconv.FormatFloat(od.Cost, 'f', -1, 64)
		reduceOnly := strconv.FormatBool(od.ReduceOnly)
		feeStr := ""
		if od.Fee != nil {
			feeStr = fmt.Sprintf("%s: %.2f", od.Fee.Currency, od.Fee.Cost)
		}
		rows = append(rows, []string{
			od.Symbol, od.ClientOrderID, od.Datetime, od.Status, od.Type,
			od.TimeInForce, od.PositionSide, od.Side,
			price, average, amount, filled, cost, reduceOnly, feeStr,
		})
	}
	return rows
}

func loadExgOrders(deps *biz.RuntimeDeps, account, exgName, market string, startMS, endMS int64, pairNums map[string]int) ([]*banexg.Order, *errs.Error) {
	save, err := dataio.NewExgOrderSet(deps, account, exgName, market)
	if err != nil {
		return nil, err
	}
	pairs := colls.KeysOfMap(pairNums)
	err = save.Download(startMS, endMS, pairs, true)
	if err != nil {
		return nil, err
	}
	var pairOrders map[string][]*banexg.Order
	pairOrders, err = save.Get(startMS, endMS, pairs, "")
	if err != nil {
		return nil, err
	}
	var exgOrders []*banexg.Order
	for _, odList := range pairOrders {
		exgOrders = append(exgOrders, odList...)
	}
	sort.Slice(exgOrders, func(i, j int) bool {
		return exgOrders[i].Timestamp < exgOrders[j].Timestamp
	})
	return exgOrders, nil
}

func readBackTestOrders(path string) ([]*ormo.InOutOrder, map[string]int, int64, int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	if info.IsDir() {
		path = filepath.Join(path, "orders.gob")
	} else if !strings.HasSuffix(path, ".gob") {
		return nil, nil, 0, 0, errors.New("orders.gob path is required")
	}
	orders, err2 := ormo.LoadOrdersGob(path)
	if err2 != nil {
		return nil, nil, 0, 0, err2
	}
	var startMS, endMS int64
	var startTFSecs int
	var maxTfSecs int
	var pairNums = make(map[string]int)
	for _, od := range orders {
		tfSecs := utils2.TFToSecs(od.Timeframe)
		if tfSecs > maxTfSecs {
			maxTfSecs = tfSecs
		}
		curEntMS := od.RealEnterMS()
		if startMS == 0 || curEntMS < startMS {
			startMS = curEntMS
			startTFSecs = tfSecs
		}
		if od.Exit != nil && od.Exit.UpdateAt > endMS {
			endMS = od.Exit.UpdateAt
		}
		num, _ := pairNums[od.Symbol]
		pairNums[od.Symbol] = num + 1
	}
	// 初始时间向前移动半个周期，防止部分订单未记录
	startMS -= int64(startTFSecs * 500)
	// Move the end time back by 2 bars to prevent the exchange order section from being filtered
	// 将结束时间，往后推移2个bar，防止交易所订单部分被过滤
	endMS += int64(maxTfSecs*1000) * 2
	return orders, pairNums, startMS, endMS, nil
}

/*
handleExitOrders 处理平仓订单，返回更新后的订单列表和已使用的平仓数量
remainFilled: 剩余需要平仓的数量
od: 交易所订单
odList: 当前持仓订单列表
excludeOd: 需要排除的订单（已经通过ClientOrderID匹配的订单）
返回值: 更新后的订单列表, 已使用的平仓数量
*/
func handleExitOrders(remainFilled float64, od *banexg.Order, odList []*ormo.InOutOrder, excludeOd *ormo.InOutOrder) ([]*ormo.InOutOrder, float64) {
	newList := make([]*ormo.InOutOrder, 0, len(odList))
	usedAmount := float64(0)
	initAmt := remainFilled
	for _, iod := range odList {
		if iod == excludeOd || iod.Exit != nil || iod.Enter.Side == od.Side {
			newList = append(newList, iod)
			continue
		}
		part := iod
		exitAmount := iod.Enter.Amount
		var rate float64
		if remainFilled < iod.Enter.Amount*0.99 {
			exitAmount = remainFilled
			part = iod.CutPart(remainFilled, remainFilled)
			rate = remainFilled / od.Filled
		} else {
			rate = iod.Enter.Amount / od.Filled
		}
		curFee := od.Fee.Cost * rate
		curFeeQuote := od.Fee.QuoteCost * rate
		part.ExitAt = od.LastUpdateTimestamp
		part.Exit = &ormo.ExOrder{
			Symbol:   part.Symbol,
			CreateAt: od.LastUpdateTimestamp,
			UpdateAt: od.LastUpdateTimestamp,
			Price:    od.Price,
			Average:  od.Average,
			Amount:   part.Enter.Amount,
			Filled:   part.Enter.Filled,
			Fee:      curFee,
			FeeQuote: curFeeQuote,
		}
		part.Status = ormo.InOutStatusFullExit
		part.UpdateProfits(od.Average)
		remainFilled -= exitAmount
		usedAmount += exitAmount
		newList = append(newList, part)
		if part != iod {
			newList = append(newList, iod)
		}
		if remainFilled <= initAmt*0.01 {
			break
		}
	}
	return newList, usedAmount
}

/*
buildExgOrders
Construct an InOutOrder from an exchange order for comparison; It is not used for real/backtesting
从交易所订单构建InOutOrder用于对比；非实盘/回测时使用
*/
func buildExgOrders(ods []*banexg.Order, clientPrefix string) map[string][]*ormo.InOutOrder {
	// 按ClientOrderID分组订单
	orderMap := make(map[string][]*banexg.Order)
	for _, od := range ods {
		if od.Filled == 0 {
			continue
		}
		orderMap[od.ClientOrderID] = append(orderMap[od.ClientOrderID], od)
	}
	jobMap := make(map[string][]*ormo.InOutOrder)
	var temps []*banexg.Order

	for _, orders := range orderMap {
		if len(orders) != 2 {
			// 不是配对订单，加入temps
			temps = append(temps, orders...)
			continue
		}

		// 确保orders[0]是较早的订单
		if orders[0].LastTradeTimestamp > orders[1].LastTradeTimestamp {
			orders[0], orders[1] = orders[1], orders[0]
		}

		// 检查是否是一买一卖
		if orders[0].Side == orders[1].Side {
			temps = append(temps, orders...)
			continue
		}
		ent, exit := orders[0], orders[1]
		if !strings.HasPrefix(ent.ClientOrderID, clientPrefix) || !strings.HasPrefix(exit.ClientOrderID, clientPrefix) {
			temps = append(temps, orders...)
			continue
		}

		// 创建InOutOrder
		iod := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{
				Symbol:  ent.Symbol,
				Short:   ent.Side == banexg.OdSideSell,
				EnterAt: ent.LastTradeTimestamp,
				ExitAt:  exit.LastTradeTimestamp,
				Status:  ormo.InOutStatusFullExit,
			},
			Enter: &ormo.ExOrder{
				Enter:    true,
				Symbol:   ent.Symbol,
				Side:     ent.Side,
				CreateAt: ent.LastTradeTimestamp,
				UpdateAt: ent.LastTradeTimestamp,
				Price:    ent.Price,
				Average:  ent.Average,
				Amount:   ent.Filled,
				Filled:   ent.Filled,
				Fee:      ent.Fee.Cost,
				FeeQuote: ent.Fee.QuoteCost,
				OrderID:  ent.ClientOrderID,
			},
			Exit: &ormo.ExOrder{
				Symbol:   exit.Symbol,
				CreateAt: exit.LastTradeTimestamp,
				UpdateAt: exit.LastTradeTimestamp,
				Price:    exit.Price,
				Average:  exit.Average,
				Amount:   exit.Filled, // 使用入场订单的数量
				Filled:   exit.Filled,
				Fee:      exit.Fee.Cost,
				FeeQuote: exit.Fee.QuoteCost,
			},
		}

		// 将InOutOrder添加到结果map
		jobMap[ent.Symbol] = append(jobMap[ent.Symbol], iod)

		inoutRate := exit.Filled / ent.Filled
		if inoutRate > 1.01 {
			// 平仓数量未耗尽，同时平仓其他订单
			remainOrder := *exit
			remainOrder.Filled = exit.Filled - ent.Filled
			remainOrder.Fee.Cost = exit.Fee.Cost * (remainOrder.Filled / exit.Filled)
			temps = append(temps, &remainOrder)
			iod.Exit.Amount = ent.Filled
			iod.Exit.Filled = ent.Filled
			iod.Exit.Fee = exit.Fee.Cost * (ent.Fee.Cost / exit.Fee.Cost)
			iod.Exit.FeeQuote = exit.Fee.QuoteCost * (ent.Fee.QuoteCost / exit.Fee.QuoteCost)
		} else if inoutRate < 0.99 {
			// 未完全平仓
			remainOrder := *ent
			remainOrder.Filled = ent.Filled - exit.Filled
			remainOrder.Fee.Cost = ent.Fee.Cost * (remainOrder.Filled / ent.Filled)
			temps = append(temps, &remainOrder)
			iod.Enter.Amount = exit.Filled
			iod.Enter.Filled = exit.Filled
			iod.Enter.Fee = ent.Fee.Cost * (exit.Fee.Cost / ent.Fee.Cost)
			iod.Enter.FeeQuote = ent.Fee.QuoteCost * (exit.Fee.QuoteCost / ent.Fee.QuoteCost)
		}
		iod.UpdateProfits(exit.Average)
	}

	// 处理未配对订单
	if len(temps) > 0 {
		// 按时间排序temps
		sort.Slice(temps, func(i, j int) bool {
			return temps[i].LastTradeTimestamp < temps[j].LastTradeTimestamp
		})

		// 对每个未配对订单执行原来的逻辑
		for _, od := range temps {
			odList, _ := jobMap[od.Symbol]
			var newList []*ormo.InOutOrder
			remainFilled := od.Filled

			// 尝试平仓现有持仓
			var usedAmount float64
			newList, usedAmount = handleExitOrders(remainFilled, od, odList, nil)
			remainFilled -= usedAmount

			jobMap[od.Symbol] = newList
			if remainFilled <= od.Filled*0.01 || !strings.HasPrefix(od.ClientOrderID, clientPrefix) {
				continue
			}

			// 创建新的入场订单
			iod := &ormo.InOutOrder{
				IOrder: &ormo.IOrder{
					Symbol:  od.Symbol,
					Short:   od.Side == banexg.OdSideSell,
					EnterAt: od.LastTradeTimestamp,
					Status:  ormo.InOutStatusFullEnter,
				},
				Enter: &ormo.ExOrder{
					Enter:    true,
					Symbol:   od.Symbol,
					Side:     od.Side,
					CreateAt: od.LastTradeTimestamp,
					UpdateAt: od.LastTradeTimestamp,
					Price:    od.Price,
					Average:  od.Average,
					Amount:   remainFilled,
					Filled:   remainFilled,
					Fee:      od.Fee.Cost * (remainFilled / od.Filled),
					FeeQuote: od.Fee.QuoteCost * (remainFilled / od.Filled),
					OrderID:  od.ClientOrderID,
				},
			}
			jobMap[od.Symbol] = append(newList, iod)
		}
	}

	return jobMap
}
