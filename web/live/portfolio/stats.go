package portfolio

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

func (h *Portfolio) LastProcessMS() int64 {
	if h.Deps.Market != nil && h.Deps.Market.PairCopied != nil {
		return h.Deps.Market.PairCopied.LastCopiedMs()
	}
	return 0
}

func (h *Portfolio) StrategyVersions() map[string]int {
	if h.Deps.Strategies == nil {
		return nil
	}
	return h.Deps.Strategies.VersionsSnapshot()
}

// syncWallet fetches the latest exchange balances into wallet. Unless force is set,
// it only fetches when the last fetch is older than acct.WalletStaleMS.
func (h *Portfolio) SyncWallet(wallet *acct.VenueBalances, force bool) error {
	if h.Deps.Core == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime core is required")
	}
	if !h.Deps.Core.IsReal() {
		return nil
	}
	exchange, exgErr := h.AccountExchange(wallet.Account)
	if exgErr != nil {
		return exgErr
	}
	if !force {
		if err := wallet.RefreshIfStaleWith(exchange, acct.WalletStaleMS); err != nil {
			return err
		}
		return nil
	}
	rsp, err := wallet.SyncBalancesWith(exchange)
	if err != nil {
		return err
	}
	rsp.Info = nil
	log.Info("RefreshWallet", zap.String("account", wallet.Account), zap.Any("rsp", rsp))
	return nil
}

// ccyPriceMS is the time of the feed price of a currency, 0 for a parity currency.
func (h *Portfolio) ccyPriceMS(coin string) int64 {
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil || h.Deps.Market.Prices.IsParityCurrency(coin) {
		return 0
	}
	return h.Deps.Market.Prices.LastKnownCcyAt(coin)
}

// walletItems are the balance items of a real account: the venue's per-coin balance report (a simulated
// account answers from its ledger instead, see walletBalance).
func (h *Portfolio) walletItems(wallet *acct.VenueBalances) []BalanceItem {
	items := make([]BalanceItem, 0)
	for coin, item := range wallet.Items {
		total := item.Total(true)
		totalFiat, priceMS := float64(0), int64(0)
		if total > 0 {
			price := h.CcyPrice(coin)
			if price > 0 {
				totalFiat = total * price
				priceMS = h.ccyPriceMS(coin)
			}
		}
		items = append(items, BalanceItem{
			Symbol:    coin,
			Total:     total,
			Upol:      item.UnrealizedPOL,
			Free:      item.Available,
			Used:      item.Used(),
			TotalFiat: totalFiat,
			PriceMS:   priceMS,
		})
	}
	return items
}

// openPositions are copies of the orders that hold a position: filled, not fully exited. The order table also keeps
// fully exited orders for a while (they are in the closed orders too) and entries that never filled.
func openPositions(table map[int64]*ormo.InOutOrder) []*ormo.InOutOrder {
	out := make([]*ormo.InOutOrder, 0, len(table))
	for _, od := range table {
		if od.Status >= ormo.InOutStatusPartEnter && od.Status < ormo.InOutStatusFullExit {
			out = append(out, od.Clone())
		}
	}
	return out
}

// todayStats are the order counts and base-currency profit of a bot: DayDone* is the realised profit (net of fees) of
// the orders closed on the current trading day of their instrument; DayOpen* is the unrealised profit of the positions
// open now, marked at the current price and net of the entry fee (a partly exited order counts whole). The two never
// share an order.
type todayStats struct {
	SchemaVersion int     `json:"schema_version"`
	Running       bool    `json:"running"`
	DayDoneNum    int     `json:"dayDoneNum"`
	DayDonePft    float64 `json:"dayDonePft"`
	DayOpenNum    int     `json:"dayOpenNum"`
	DayOpenPft    float64 `json:"dayOpenPft"`
	// Stale tells that the open profit rests on a price older than the freshness bound, or on none; PriceAtMS is
	// the time of the oldest price behind it (both omitted with no open position or no price feed).
	Stale         bool  `json:"stale,omitempty"`
	PriceAtMS     int64 `json:"price_at_ms,omitempty"`
	HistoryShared bool  `json:"history_shared_across_accounts,omitempty"`
	// FxUnavailable lists currencies without a rate; their profit is not in the sums.
	FxUnavailable []string `json:"fxUnavailable"`
	// OrderRejects counts, by reason code, the order requests refused since the bot started (e.g. size_rejected: below
	// the venue's minimum): a bot whose every entry is refused runs without trading.
	OrderRejects map[string]int `json:"orderRejects,omitempty"`
}

func (h *Portfolio) todayStatsCore(ctx context.Context, acc string) (*todayStats, error) {
	openOds, lock := h.OpenOrders(acc)
	if lock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	lock.Lock()
	openList := openPositions(openOds)
	lock.Unlock()
	for _, od := range openList { // marked at the current price, like the order list and the position view
		price := h.PriceSid(int32(od.Sid))
		if price <= 0 { // no current price: the last one is shown, dated (openList holds copies)
			price, _ = h.lastKnown(od)
		}
		if price > 0 {
			od.UpdateProfits(price)
		}
	}
	dayOpenNum := len(openList)
	nowMS := h.NowMS()
	conv := h.Deps.BaseConv(acc, openList)
	dayOpenPft, fxMissing := common.DayPnL(openList, conv, func(*ormo.InOutOrder) int64 { return nowMS })

	// Orders finished on the current trading day of their instrument (not the UTC day)
	taskId := h.TaskID(acc)
	dayDoneNum := 0
	dayDonePft := float64(0)
	var today []*ormo.InOutOrder
	if taskId > 0 {
		sess, conn, err := h.OrderConn(false)
		if err != nil {
			return nil, err
		}
		orders, err := sess.GetOrders(ctx, ormo.GetOrdersArgs{
			TaskID:      taskId,
			Status:      2, // 已完成状态
			Account:     h.HistoryAccount(acc),
			CloseAfter:  nowMS - common.TradingDayLookbackMS,
			CloseBefore: nowMS,
		})
		conn.Close()
		if err != nil {
			return nil, err
		}
		for _, od := range orders {
			if common.OnCurrentTradingDay(h.OrderCalendar(od), od.RealExitMS(), nowMS) {
				today = append(today, od)
			}
		}
		var doneMissing []string
		dayDonePft, doneMissing = common.DayPnL(today, h.Deps.BaseConv(acc, today), func(od *ormo.InOutOrder) int64 { return od.RealExitMS() })
		fxMissing = common.AddMissingCurrencies(fxMissing, doneMissing...)
		dayDoneNum = len(today)
	}
	res := &todayStats{SchemaVersion: common.SchemaTodayStats, Running: taskId > 0, DayDoneNum: dayDoneNum, DayDonePft: dayDonePft, DayOpenNum: dayOpenNum, DayOpenPft: dayOpenPft}
	if h.Deps.Strategies != nil {
		res.OrderRejects = h.Deps.Strategies.RejectCounts()
		if len(res.OrderRejects) == 0 {
			res.OrderRejects = nil
		}
	}
	res.PriceAtMS, res.Stale = h.openPriceAge(openList, nowMS)
	// profits are in the base currency; these currencies have no rate and are not in the sums
	res.FxUnavailable = fxMissing
	res.HistoryShared = h.Unattributed(today...)
	if res.FxUnavailable == nil {
		res.FxUnavailable = []string{}
	}
	return res, nil
}

// lastKnown is the newest price of an order's instrument whatever its age, for display only.
func (h *Portfolio) lastKnown(od *ormo.InOutOrder) (float64, int64) {
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil {
		return 0, 0
	}
	return h.Deps.Market.Prices.LastKnownAt(int32(od.Sid))
}

// openPriceAge dates the prices behind the profit of the open positions: the oldest one (price or currency rate),
// and whether one is missing or older than a live decision would read.
func (h *Portfolio) openPriceAge(orders []*ormo.InOutOrder, nowMS int64) (atMS int64, stale bool) {
	if h.Deps.Market == nil || h.Deps.Market.Prices == nil {
		return 0, false
	}
	older := func(at int64) {
		if atMS == 0 || at < atMS {
			atMS = at
		}
		stale = stale || nowMS-at > marketstate.DecisionPriceMaxAgeMS
	}
	for _, od := range orders {
		if od.Enter == nil || od.Enter.Filled <= 0 {
			continue // nothing held yet: no profit rests on a price
		}
		if price, at := h.lastKnown(od); price > 0 {
			older(at)
		} else {
			stale = true
		}
		if at := h.ccyPriceMS(od.Currency()); at > 0 {
			older(at)
		}
	}
	return atMS, stale
}

// accountStatistics is the whole-history statistics of the bot orders of an account.
type accountStatistics struct {
	HistoryShared     bool     `json:"history_shared_across_accounts,omitempty"`
	SchemaVersion     int      `json:"schema_version"`
	FxUnavailable     []string `json:"fxUnavailable"`
	DoneProfitMean    float64  `json:"doneProfitMean"`
	DoneProfitPctMean float64  `json:"doneProfitPctMean"`
	DoneProfitSum     float64  `json:"doneProfitSum"`
	DoneProfitPctSum  float64  `json:"doneProfitPctSum"`
	AllProfitMean     float64  `json:"allProfitMean"`
	AllProfitPctMean  float64  `json:"allProfitPctMean"`
	AllProfitSum      float64  `json:"allProfitSum"`
	AllProfitPctSum   float64  `json:"allProfitPctSum"`
	OrderNum          int      `json:"orderNum"`
	DoneOrderNum      int      `json:"doneOrderNum"`
	FirstOdTs         int64    `json:"firstOdTs"`
	LastOdTs          int64    `json:"lastOdTs"`
	AvgDuration       int64    `json:"avgDuration"`
	BestPair          string   `json:"bestPair"`
	BestProfitPct     float64  `json:"bestProfitPct"`
	WinNum            int      `json:"winNum"`
	LossNum           int      `json:"lossNum"`
	ProfitFactor      *float64 `json:"profitFactor"` // null without a loss: the ratio has no value
	WinRate           float64  `json:"winRate"`
	Expectancy        float64  `json:"expectancy"`
	ExpectancyRatio   float64  `json:"expectancyRatio"`
	MaxDrawdownPct    float64  `json:"maxDrawdownPct"`
	// Stale and PriceAtMS date the prices behind the open orders in the all-orders sums (see todayStats).
	Stale          bool             `json:"stale,omitempty"`
	PriceAtMS      int64            `json:"price_at_ms,omitempty"`
	MaxDrawdownVal float64          `json:"maxDrawdownVal"`
	TotalCost      float64          `json:"totalCost"`
	BotStartMs     int64            `json:"botStartMs"`
	RunTfs         []string         `json:"runTfs"`
	Markets        []core.MarketRef `json:"markets"`
	Pairs          []string         `json:"pairs"`
}

// realisedByDay sums the realised profit of closed orders per trading date. A profit belongs to the trading day
// of the instrument's calendar on which the order exited (the same day /today_num counts it on), not to the day
// it was entered.
type realisedByDay map[int32]float64

func (d realisedByDay) add(cal *calendar.Calendar, od *ormo.InOutOrder, profit float64) {
	d[ormo.TradingDate(cal, od.RealExitMS(), false)] += profit
}

// series is the daily profits in date order.
func (d realisedByDay) series() []float64 {
	keys := colls.KeysOfMap(d)
	slices.Sort(keys)
	out := make([]float64, 0, len(keys))
	for _, key := range keys {
		out = append(out, d[key])
	}
	return out
}

func (h *Portfolio) statisticsCore(ctx context.Context, acc string) (*accountStatistics, error) {
	sess, conn, err := h.OrderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	taskId := h.TaskID(acc)
	orders, err := sess.GetOrders(ctx, ormo.GetOrdersArgs{
		TaskID:  taskId,
		Account: h.HistoryAccount(acc),
	})
	if err != nil {
		return nil, err
	}
	historyShared := h.Unattributed(orders...)
	// an execution-backed runtime stores closed orders only: add its open projections like /orders does
	if h.OrderReadExecutionBacked(acc) {
		projected, err := h.projectedOpenOrders(ctx, acc, newBotOrderFilter(BotOrderArgs{}, false), BotOrderArgs{})
		if err != nil {
			return nil, err
		}
		orders = append(orders, projected...)
	}
	_, _, backed, _ := h.ExecutionAccount(acc)
	var wallets *acct.VenueBalances
	if !backed {
		if h.UnboundAccount(acc) {
			return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
		}
		if wallets = h.Wallet(acc); wallets == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
		}
	}
	var totalDuration int64 // All order holding seconds 所有订单持仓秒数
	var profitSum, profitRateSum, totalCost float64
	var doneProfitSum, doneProfitRateSum, doneTotalCost float64
	var curMS = h.NowMS()
	var odNum, winNum, lossNum, doneNum int
	var winValue, lossValue float64
	var bestPair string
	var bestRate float64
	var open []*ormo.InOutOrder // their profit is part of the all-orders sums
	// profits are base currency amounts; a day is the trading day of the order's instrument
	conv := h.Deps.BaseConv(acc, orders)
	var fxMissing []string
	dayPft := make(realisedByDay) // trading date (YYYYMMDD) of the exit -> realised profit, 每日利润
	for _, od := range orders {
		if od.Status < ormo.InOutStatusPartEnter || od.Status > ormo.InOutStatusFullExit {
			continue
		}
		odNum += 1
		durat := od.RealExitMS() - od.RealEnterMS()
		if durat < 0 {
			durat = curMS - od.RealEnterMS()
		}
		totalDuration += durat / 1000
		rateAt := od.RealExitMS()
		if rateAt <= 0 {
			rateAt = curMS
		}
		pft, pftOK := conv.Convert(od.Profit, od.Currency(), rateAt)
		if !pftOK {
			fxMissing = append(fxMissing, od.Currency())
			continue
		}
		if od.Status < ormo.InOutStatusFullExit {
			open = append(open, od)
		}
		profitSum += pft
		profitRateSum += od.ProfitRate
		totalCost += od.EnterCost()
		if od.Status == ormo.InOutStatusFullExit {
			doneNum += 1
			if od.ProfitRate > bestRate {
				bestRate = od.ProfitRate
				bestPair = od.Symbol
			}
			if pft > 0 {
				winNum += 1
				winValue += pft
			} else {
				lossNum += 1
				lossValue -= pft
			}
			doneProfitSum += pft
			doneProfitRateSum += od.ProfitRate
			doneTotalCost += od.EnterCost()
			dayPft.add(h.OrderCalendar(od), od, pft)
		}
	}
	dayProfits := dayPft.series() // Daily Profit 每日利润
	doneProfitMean := doneProfitSum / float64(max(1, doneNum))
	profitMean := profitSum / float64(max(1, odNum))
	profitFactor := ratioToLoss(winValue, lossValue)
	winRate := float64(winNum) / float64(max(1, doneNum))

	// the database returns orders by ID, not by entry time
	firstEntMs, lastEntMs := int64(0), int64(0)
	for _, od := range orders {
		if od.Status < ormo.InOutStatusPartEnter || od.Status > ormo.InOutStatusFullExit {
			continue
		}
		at := od.RealEnterMS()
		if firstEntMs == 0 || at < firstEntMs {
			firstEntMs = at
		}
		lastEntMs = max(lastEntMs, at)
	}

	expProfit, expRatio := stats.CalcExpectancy(dayProfits)
	var totalLegal float64
	if _, metrics, _, _ := h.ExecutionAccount(acc); backed {
		totalLegal = metrics.Equity
	} else {
		if err := h.SyncWallet(wallets, false); err != nil {
			log.Warn("refresh stale wallet fail", zap.String("account", acc), zap.Error(err))
		}
		totalLegal = wallets.TotalLegal(nil, true)
	}
	initBalance := totalLegal - profitSum
	ddPct, ddVal := accountDrawdown(dayProfits, initBalance)

	jobs := h.Jobs(acc)
	pairs := make(map[string]bool)
	tfMap := make(map[string]bool)
	for key := range jobs {
		arr := strings.Split(key, "_")
		if len(arr) < 2 {
			continue
		}
		pairs[arr[0]] = true
		tfMap[arr[1]] = true
	}
	fxUnavailable := common.AddMissingCurrencies(nil, fxMissing...)
	if fxUnavailable == nil {
		fxUnavailable = []string{}
	}
	priceAtMS, stale := h.openPriceAge(open, curMS)
	return &accountStatistics{
		Stale:             stale,
		PriceAtMS:         priceAtMS,
		SchemaVersion:     common.SchemaStatistics,
		HistoryShared:     historyShared,
		FxUnavailable:     fxUnavailable,
		DoneProfitMean:    doneProfitMean,
		DoneProfitPctMean: doneProfitRateSum / float64(max(1, doneNum)) * 100,
		DoneProfitSum:     doneProfitSum,
		DoneProfitPctSum:  doneProfitSum / max(1e-6, doneTotalCost) * 100,
		AllProfitMean:     profitMean,
		AllProfitPctMean:  profitRateSum / float64(max(1, odNum)) * 100,
		AllProfitSum:      profitSum,
		AllProfitPctSum:   profitSum / max(1e-6, totalCost) * 100,
		OrderNum:          odNum,
		DoneOrderNum:      doneNum,
		FirstOdTs:         firstEntMs / 1000,
		LastOdTs:          lastEntMs / 1000,
		AvgDuration:       totalDuration / int64(max(1, odNum)),
		BestPair:          bestPair,
		BestProfitPct:     bestRate,
		WinNum:            winNum,
		LossNum:           lossNum,
		ProfitFactor:      profitFactor,
		WinRate:           winRate,
		Expectancy:        expProfit,
		ExpectancyRatio:   expRatio,
		MaxDrawdownPct:    ddPct * 100,
		MaxDrawdownVal:    ddVal,
		TotalCost:         totalCost,
		BotStartMs:        h.StartAt(),
		RunTfs:            colls.KeysOfMap(tfMap),
		Markets:           h.MarketRefs(),
		Pairs:             colls.KeysOfMap(pairs),
	}, nil
}

// taskPairsArgs is a time range, in milliseconds, of pair statistics.
type taskPairsArgs struct {
	Start int64 `json:"start" query:"start"`
	Stop  int64 `json:"stop" query:"stop"`
}

type taskPairsOut struct {
	SchemaVersion int      `json:"schema_version"`
	Pairs         []string `json:"pairs"`
	HistoryShared bool     `json:"history_shared_across_accounts,omitempty"`
}

func (h *Portfolio) taskPairsCore(ctx context.Context, acc string, data taskPairsArgs) (*taskPairsOut, error) {
	sess, conn, err := h.OrderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	taskId := h.TaskID(acc)
	if data.Stop == 0 {
		data.Stop = math.MaxInt64
	}
	query := ormo.GetTaskPairsParams{TaskID: taskId, EnterAt: data.Start, EnterAt_2: data.Stop}
	pairs, unattributed, pairsErr := sess.AccountTaskPairs(ctx, query, h.HistoryAccount(acc))
	if pairsErr != nil {
		return nil, pairsErr
	}
	return &taskPairsOut{SchemaVersion: common.SchemaTaskPairs, Pairs: pairs, HistoryShared: unattributed}, nil
}

type GroupItem struct {
	Key       string  `json:"key"`
	HoldHours float64 `json:"holdHours"`
	TotalCost float64 `json:"totalCost"`
	ProfitSum float64 `json:"profitSum"`
	ProfitPct float64 `json:"profitPct"`
	CloseNum  int     `json:"closeNum"`
	WinNum    int     `json:"winNum"`
	// WinRate is WinNum/CloseNum (0..1) of the group; the UI shows it instead of recomputing it.
	WinRate float64            `json:"winRate"`
	Orders  []*ormo.InOutOrder `json:"-"`
}

func PerformanceDate(timestamp int64, period string, location *time.Location) string {
	date := time.UnixMilli(timestamp).In(location)
	switch period {
	case "month":
		return date.Format("2006-01")
	case "week":
		y, m, d := date.Date()
		daysFromMonday := (int(date.Weekday()) + 6) % 7
		date = time.Date(y, m, d-daysFromMonday, 0, 0, 0, 0, time.UTC)
	}
	return date.Format(time.DateOnly)
}

func groupOrders(orders []*ormo.InOutOrder, odKey func(od *ormo.InOutOrder) string) []*GroupItem {
	var itemMap = map[string]*GroupItem{}
	hourMSecs := float64(utils2.TFToSecs("1h") * 1000)
	for _, od := range orders {
		key := odKey(od)
		gp, ok := itemMap[key]
		if !ok {
			gp = &GroupItem{Key: key}
			itemMap[key] = gp
		}
		holdHours := float64(od.RealExitMS()-od.RealEnterMS()) / hourMSecs
		gp.CloseNum += 1
		gp.ProfitSum += od.Profit
		gp.TotalCost += od.EnterCost()
		gp.HoldHours += holdHours
		gp.Orders = append(gp.Orders, od)
		if od.Profit > 0 {
			gp.WinNum += 1
		}
	}
	for _, gp := range itemMap {
		if gp.TotalCost > 0 {
			gp.ProfitPct = gp.ProfitSum / gp.TotalCost
		}
		gp.HoldHours /= float64(gp.CloseNum)
		gp.WinRate = float64(gp.WinNum) / float64(gp.CloseNum)
	}
	var res = make([]*GroupItem, 0, len(itemMap))
	for _, v := range itemMap {
		res = append(res, v)
	}
	slices.SortFunc(res, func(a, b *GroupItem) int {
		if a.Key <= b.Key {
			return -1
		}
		return 1
	})
	return res
}

// HoldDurations is the mean holding time in seconds of the closed orders with a positive (Wins), zero (Draws)
// and negative (Losses) profit; a class without orders is 0.
type HoldDurations struct {
	Wins   float64 `json:"wins"`
	Draws  float64 `json:"draws"`
	Losses float64 `json:"losses"`
}

func holdDurations(orders []*ormo.InOutOrder) *HoldDurations {
	var sums [3]float64
	var nums [3]int
	for _, od := range orders {
		idx := 1
		if od.Profit > 0 {
			idx = 0
		} else if od.Profit < 0 {
			idx = 2
		}
		sums[idx] += float64(od.RealExitMS()-od.RealEnterMS()) / 1000
		nums[idx]++
	}
	mean := func(i int) float64 {
		if nums[i] == 0 {
			return 0
		}
		return sums[i] / float64(nums[i])
	}
	return &HoldDurations{Wins: mean(0), Draws: mean(1), Losses: mean(2)}
}

// groupTotal aggregates all orders into one unkeyed group; no orders gives a zero group.
func groupTotal(orders []*ormo.InOutOrder) *GroupItem {
	if all := groupOrders(orders, func(*ormo.InOutOrder) string { return "" }); len(all) > 0 {
		return all[0]
	}
	return &GroupItem{}
}

type GroupSta struct {
	*GroupItem
	Nums    []int `json:"nums"`
	MinTime int64 `json:"minTime"`
	MaxTime int64 `json:"maxTime"`
}

// groupStaWindow parses the time window of a group statistics request in its display timezone.
func (h *Portfolio) groupStaWindow(data groupStatsIn) (startMS, endMS int64, err error) {
	location, locationErr := h.DisplayLocation(data.Timezone)
	if locationErr != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, locationErr)
	}
	if data.StartTime != "" {
		if startMS, err = btime.ParseTimeMSInLocation(data.StartTime, location); err != nil {
			return 0, 0, errs.New(errs.CodeParamInvalid, err)
		}
	}
	if data.EndTime != "" {
		if endMS, err = btime.ParseTimeMSInLocation(data.EndTime, location); err != nil {
			return 0, 0, errs.New(errs.CodeParamInvalid, err)
		}
	}
	return startMS, endMS, nil
}

// GroupStaPage is the reply of GET /group_sta: the groups with their sampled order series. It has the shape of
// op.Page (items, next_cursor) plus the schema version; the list is never paged.
type GroupStaPage struct {
	SchemaVersion int         `json:"schema_version"`
	Items         []*GroupSta `json:"items"`
	NextCursor    string      `json:"next_cursor,omitempty"`
	HistoryShared bool        `json:"history_shared_across_accounts,omitempty"`
}

// Next implements op.Cursorer.
func (p GroupStaPage) Next() string { return p.NextCursor }

func (h *Portfolio) groupStaCore(ctx context.Context, acc string, data groupStatsIn) (*GroupStaPage, error) {
	startMS, endMS, windowErr := h.groupStaWindow(data)
	if windowErr != nil {
		return nil, windowErr
	}
	sess, conn, err := h.OrderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	taskId := h.TaskID(acc)
	var symbols []string
	if data.Symbol != "" {
		symbols = strings.Split(data.Symbol, ",")
	}
	orders, err := sess.GetOrders(ctx, ormo.GetOrdersArgs{
		TaskID:      taskId,
		Strategy:    data.Strategy,
		Pairs:       symbols,
		CloseAfter:  startMS,
		CloseBefore: endMS,
		EnterTag:    data.EnterTag,
		ExitTag:     data.ExitTag,
		Account:     h.HistoryAccount(acc),
	})
	if err != nil {
		return nil, err
	}
	groups := groupOrders(orders, func(od *ormo.InOutOrder) string {
		if data.GroupBy == "strategy" {
			return od.Strategy
		} else if data.GroupBy == "enter_tag" {
			return fmt.Sprintf("%v:%v", od.Strategy, od.EnterTag)
		} else if data.GroupBy == "exit_tag" {
			return fmt.Sprintf("%v:%v", od.Strategy, od.ExitTag)
		}
		return od.Symbol
	})
	staList := make([]*GroupSta, 0, len(groups))
	for _, g := range groups {
		odNums, minTime, maxTime := metrics.SampleOdNums(g.Orders, 300)
		staList = append(staList, &GroupSta{
			GroupItem: g,
			Nums:      odNums,
			MinTime:   minTime,
			MaxTime:   maxTime,
		})
	}
	return &GroupStaPage{SchemaVersion: common.SchemaGroupStats, Items: staList, HistoryShared: h.Unattributed(orders...)}, nil
}

// accountDrawdown is the deepest daily drawdown (ratio, amount) of an account. The starting balance is the
// first peak: a loss on the first traded day is a drawdown.
func accountDrawdown(dayProfits []float64, initBalance float64) (float64, float64) {
	pct, val, _, _, _, _ := stats.CalcMaxDrawDown(append([]float64{0}, dayProfits...), initBalance)
	return pct, val
}

// ratioToLoss is gross profit over gross loss. Without a loss there is no finite ratio and none is invented.
func ratioToLoss(win, loss float64) *float64 {
	if loss = math.Abs(loss); loss == 0 {
		return nil
	}
	ratio := win / loss
	return &ratio
}
