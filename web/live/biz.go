package live

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/wshub"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"github.com/sasha-s/go-deadlock"
)

// apiHandlers owns the concrete runtime dependencies used by one API server.
// Every read goes through deps: a missing dependency yields a neutral value or
// an error, never process-wide state.
type apiHandlers struct {
	deps           *biz.RuntimeDeps
	gatewayRead    bool
	remote         *biz.RemoteCommandService
	strategyStatus strategyStatusTracker
	lifecycle      dashboardLifecycle
	approvals      *approval.Service
	events         *wshub.Hub[string]

	journal   mcp.Idempotency // MCP write idempotency journal of this handler set
	proposals *scriptProposals
	lazyMu    sync.Mutex // guards scriptEnvCache and connectSvc
	// scriptEnvCache and connectSvc are built on first use.
	scriptEnvCache *scriptmcp.Env
	connectSvc     *connect.Service
}

func newAPIHandlers(deps *biz.RuntimeDeps) *apiHandlers {
	if deps == nil {
		// An unbound handler owns an empty runtime: its routes fail closed.
		deps = &biz.RuntimeDeps{}
	}
	return &apiHandlers{deps: deps, events: wshub.New[string](wshub.Options{}), remote: biz.NewRemoteCommandServiceWithRuntimeDeps(*deps),
		proposals: &scriptProposals{items: map[string]*scriptPending{}, now: time.Now}}
}

func (h *apiHandlers) regApiBiz(api fiber.Router) {
	h.mountBotOps(api)
	api.Get("/balance", h.getBalance)
	api.Get("/account_snapshot", h.getAccountSnapshot)
	api.Post("/refresh_wallet", h.requireLegacyWriteRole("operate"), h.postRefreshWallet)
	api.Get("/today_num", h.getTodayNum)
	api.Get("/statistics", h.getStatistics)
	api.Get("/incomes", h.getIncomes)
	api.Get("/task_pairs", h.getTaskPairs)
	api.Get("/exs_map", h.getExsMap)
	api.Get("/orders", h.getOrders)
	api.Get("/trade_summary", h.getTradeSummary)
	h.regOrderReadAPI(api)
	api.Post("/calc_profits", h.requireLegacyWriteRole("trade"), h.postCalcProfits)
	api.Post("/exit_order", h.requireLegacyWriteRole("trade"), h.postExitOrder)
	api.Post("/close_exg_pos", h.requireLegacyWriteRole("trade"), h.postCloseExgPos)
	api.Post("/delay_entry", h.requireLegacyWriteRole("trade"), h.postDelayEntry)
	api.Get("/config", h.getConfig)
	api.Get("/stg_jobs", h.getStratJobs)
	api.Get("/performance", h.getPerformance)
	api.Get("/equity_curve", h.getEquityCurve)
	api.Post("/start_down_trade", h.requireLegacyWriteRole("operate"), h.postStartDownTrade)
	api.Get("/get_down_trade", h.getDownTrade)
	api.Get("/group_sta", h.getGroupSta)
	api.Get("/log", h.getLog)
	api.Get("/bot_info", h.getBotInfo)
	api.Get("/private_exchange_data", h.getPrivateExchangeData)
	h.regStatusAPI(api)
	h.regOrderHaltAPI(api)
	api.Get("/lifecycle", h.getLifecycle)
	h.regFactorAPI(api)
	h.regOpsAPI(api)
	h.regAgentAPI(api)
	h.regScriptAPI(api)
	h.regKillSwitchAPI(api)
	h.regConfigEditAPI(api)
	h.regSettingsDiagnosticsAPI(api)
}

func (h *apiHandlers) wallet(account string) *biz.BanWallets {
	if h.deps.Trading == nil {
		return nil
	}
	return h.deps.Trading.Wallet(account)
}

func (h *apiHandlers) openOrders(account string) (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if h.deps.Orders == nil {
		return nil, nil
	}
	return h.deps.Orders.GetOpenODs(account)
}

func (h *apiHandlers) taskID(account string) int64 {
	if h.deps.Orders == nil {
		return -1
	}
	return h.deps.Orders.GetTaskID(account)
}

func (h *apiHandlers) orderConn(write bool) (*ormo.Queries, *orm.TrackedDB, *errs.Error) {
	if h.deps.Orders == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	return h.deps.Orders.Conn(write)
}

func (h *apiHandlers) orderReadConn(ctx context.Context) (*ormo.Queries, *orm.TrackedDB, *errs.Error) {
	if h.deps.Orders == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	return h.deps.Orders.ReadConn(ctx)
}

// accountExchange is the trading venue of an account (the broker of the markets it trades). An account without a
// broker market, or one that trades several venues, yields the typed not-supported error.
func (h *apiHandlers) accountExchange(account string) (banexg.BanExchange, *errs.Error) {
	if h.deps.Markets.Len() == 0 {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime markets are required")
	}
	return h.deps.Markets.AccountExchange(account)
}

// symbolMarket is the market that serves a canonical symbol, nil when no market of the runtime does.
func (h *apiHandlers) symbolMarket(symbol string) *exg.MarketCtx {
	if h.deps.Symbols == nil {
		return nil
	}
	return h.deps.Symbols.MarketForSymbol(symbol)
}

// symbolIsContract reports whether a canonical symbol is a contract of the runtime's catalog.
func (h *apiHandlers) symbolIsContract(symbol string) bool {
	if h.deps.Symbols == nil {
		return false
	}
	ins, err := h.deps.Symbols.Resolve(symbol)
	return err == nil && ins.IsContract()
}

// marketRefs lists the runtime's markets (label, profile, data venue, trading venue, venue market type).
func (h *apiHandlers) marketRefs() []core.MarketRef {
	refs := h.deps.Core.MarketRefs()
	if refs == nil {
		refs = []core.MarketRef{}
	}
	return refs
}

func (h *apiHandlers) startAt() int64 {
	if h.deps.Core != nil {
		return h.deps.Core.StartAt
	}
	return 0
}

func (h *apiHandlers) noEnterUntil(account string) int64 {
	if h.deps.Core == nil {
		return 0
	}
	until, _ := h.deps.Core.NoEnterUntilFor(account)
	return until
}

func (h *apiHandlers) runEnv() string {
	if h.deps.Core != nil {
		return h.deps.Core.RunEnv
	}
	return ""
}

func (h *apiHandlers) lastProcessMS() int64 {
	if h.deps.Market != nil && h.deps.Market.PairCopied != nil {
		return h.deps.Market.PairCopied.LastCopiedMs()
	}
	return 0
}

func (h *apiHandlers) nowMS() int64 {
	if h.deps.Clock != nil {
		return h.deps.Clock.TimeMS()
	}
	return 0
}

// price is the latest price of a pair name (`label@symbol`, or a symbol one market lists); 0 when unknown or the
// symbol is ambiguous across markets.
func (h *apiHandlers) price(pair string) float64 {
	if h.deps.Market == nil || h.deps.Market.Prices == nil || h.deps.Symbols == nil {
		return 0
	}
	label, symbol := h.deps.Symbols.SplitPairName(pair)
	ins, err := h.deps.Symbols.Lookup(symbol, label)
	if err != nil || ins == nil {
		return 0
	}
	return h.priceSid(ins.ID)
}

// priceSid is the latest price of an instrument.
func (h *apiHandlers) priceSid(sid int32) float64 {
	if h.deps.Market == nil || h.deps.Market.Prices == nil {
		return 0
	}
	return h.deps.Market.Prices.GetPriceSafeExpAt(h.nowMS(), sid, "", com.PriceExpireMS)
}

// ccyPrice is the latest price of a currency in the account's base currency.
func (h *apiHandlers) ccyPrice(code string) float64 {
	if h.deps.Market == nil || h.deps.Market.Prices == nil {
		return 0
	}
	return h.deps.Market.Prices.GetCcyPriceAt(h.nowMS(), code, "", com.PriceExpireMS)
}

// jobs returns the jobs of an account by `pair_timeframe`, where pair is the configured name of the instrument
// (`label@symbol` when several markets list the symbol, so two markets never share a key).
func (h *apiHandlers) jobs(account string) map[string]map[string]*strat.StratJob {
	if h.deps.Strategies == nil {
		return nil
	}
	res := make(map[string]map[string]*strat.StratJob)
	for key, items := range h.deps.Strategies.JobMapsView(account) {
		name := ""
		if h.deps.Symbols != nil {
			name = h.deps.Symbols.PairName(h.deps.Symbols.BySID(key.Sid))
		}
		if name == "" {
			for _, job := range items {
				if job != nil && job.Ins != nil {
					name = job.Ins.Symbol
					break
				}
			}
		}
		res[name+"_"+key.TF] = items
	}
	return res
}

func (h *apiHandlers) strategyVersions() map[string]int {
	if h.deps.Strategies == nil {
		return nil
	}
	return h.deps.Strategies.VersionsSnapshot()
}

func (h *apiHandlers) configView() *config.Config {
	return h.deps.ConfigView()
}

// symbolMap lists the instruments of every market of the runtime by canonical symbol (symbols are unique across
// the markets of one runtime).
func (h *apiHandlers) symbolMap() map[string]*orm.Instrument {
	if h.deps.Symbols == nil || h.deps.Core == nil {
		return nil
	}
	res := make(map[string]*orm.Instrument)
	for _, market := range h.deps.Markets.List() {
		for symbol, ins := range h.deps.Symbols.MarketSymbols(market) {
			if _, ok := res[symbol]; !ok {
				res[symbol] = ins
			}
		}
	}
	return res
}

// delegatedAccessKey marks requests of routes mounted by RegisterBotAPI, whose
// caller owns authentication and authorization.
type delegatedAccessKey struct{}

type FnAccCB = func(acc string) error

func wrapAccount(c *fiber.Ctx, cb FnAccCB) error {
	account := c.Get("X-Account")
	if account == "" {
		return fiber.NewError(fiber.StatusBadRequest, "header `X-Account` missing")
	}
	// Deny by default: a request that never passed an auth middleware carries no
	// account grants and must not reach the callback. Only an embedding caller that
	// mounted the routes through RegisterBotAPI (access control delegated) skips it.
	roles, ok := c.Locals("accounts").(map[string]string)
	if !ok {
		if delegated, _ := c.Locals(delegatedAccessKey{}).(bool); delegated {
			return cb(account)
		}
		return fiber.NewError(fiber.StatusForbidden, "account unauthorized")
	}
	if _, allowed := roles[account]; !allowed {
		return fiber.NewError(fiber.StatusForbidden, "account unauthorized")
	}
	return cb(account)
}

// executionAccount reports whether orders of this runtime are owned by an
// execution account, and whether that account is remote (behind a Hub).
func (h *apiHandlers) executionAccount(account string) (currency string, metrics strat.AccountMetrics, backed, remote bool) {
	return biz.ExecutionAccountBalance(*h.deps, account)
}

const errExecutionOwnedPosition = "positions belong to the execution account; close the strategy orders instead of sending a raw exchange order"
const errNoAccountBinding = "this robot has neither an order manager nor an execution account binding for the account (factor-only Hub robot); account balance, orders and exchange data are unavailable here"
const errNoOrderManager = "this robot has no order manager for the account, so strategy orders cannot be closed from the dashboard"
const errHubPrivateData = "this robot holds no account credentials; private exchange data is available from the Hub account owner only"

// unboundAccount reports a runtime that can answer nothing about the account:
// it has no order manager and its orders are not owned by an execution account
// either. A factor-only Hub robot normally has a read-only biz.HubAccountReader
// binding (entry/factor_hub.go) and is then execution-backed; only a runtime
// without one lands here.
func (h *apiHandlers) unboundAccount(account string) bool {
	if h.orderReadExecutionBacked(account) {
		return false
	}
	// Only data-mode runtimes (no legacy trading composition at all) are refused;
	// a legacy runtime always builds its order manager before the API starts.
	if h.deps.Core == nil || h.deps.Core.RunMode != core.RunModeData {
		return false
	}
	return h.deps.Trading == nil || h.deps.Trading.OrderManager(account) == nil
}

func (h *apiHandlers) orderReadExecutionBacked(account string) bool {
	if h.gatewayRead {
		return h.deps.SharedExecution != nil || h.deps.HubOrderBridge != nil || biz.BoundHubAccountReader(*h.deps) != nil
	}
	_, _, backed, _ := h.executionAccount(account)
	return backed
}

func (h *apiHandlers) getBalance(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		result, err := h.readBalance(c.UserContext(), account)
		if err != nil {
			return err
		}
		return c.JSON(result)
	})
}

// syncWallet fetches the latest exchange balances into wallet. Unless force is set,
// it only fetches when the last fetch is older than biz.WalletStaleMS.
func (h *apiHandlers) syncWallet(wallet *biz.BanWallets, force bool) error {
	if h.deps.Core == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime core is required")
	}
	if !h.deps.Core.EnvReal {
		return nil
	}
	exchange, exgErr := h.accountExchange(wallet.Account)
	if exgErr != nil {
		return exgErr
	}
	if !force {
		if err := wallet.RefreshIfStaleWith(exchange, biz.WalletStaleMS); err != nil {
			return err
		}
		return nil
	}
	rsp, err := wallet.SyncBalancesWith(exchange)
	if err != nil {
		return err
	}
	rsp.Info = nil
	log.Info("RefreshWallet", zap.String("acc", wallet.Account), zap.Any("rsp", rsp))
	return nil
}

// walletItems are the balance items of a real account: the venue's per-coin balance report (a simulated
// account answers from its ledger instead, see walletBalance).
func (h *apiHandlers) walletItems(wallet *biz.BanWallets) []map[string]interface{} {
	items := make([]map[string]interface{}, 0)
	for coin, item := range wallet.Items {
		total := item.Total(true)
		totalFiat := float64(0)
		if total > 0 {
			price := h.ccyPrice(coin)
			if price > 0 {
				totalFiat = total * price
			}
		}
		items = append(items, map[string]interface{}{
			"symbol":     coin,
			"total":      total,
			"upol":       item.UnrealizedPOL,
			"free":       item.Available,
			"used":       item.Used(),
			"total_fiat": totalFiat,
		})
	}
	return items
}

func (h *apiHandlers) postRefreshWallet(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		data, err := h.refreshWalletCore(c.UserContext(), account)
		if err != nil {
			return err
		}
		return c.JSON(data)
	})
}

// refreshWalletCore re-reads the balances of an account from the exchange.
func (h *apiHandlers) refreshWalletCore(ctx context.Context, account string) (map[string]any, error) {
	if _, _, backed, _ := h.executionAccount(account); backed {
		return h.readBalance(ctx, account)
	}
	if h.unboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	wallet := h.wallet(account)
	if wallet == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
	}
	if err := h.syncWallet(wallet, true); err != nil {
		return nil, err
	}
	return h.walletBalance(wallet), nil
}

func (h *apiHandlers) getTodayNum(c *fiber.Ctx) error {
	return wrapAccount(c, func(acc string) error {
		res, err := h.todayStatsCore(c.UserContext(), acc)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

func (h *apiHandlers) todayStatsCore(ctx context.Context, acc string) (map[string]any, error) {
	openOds, lock := h.openOrders(acc)
	if lock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	lock.Lock()
	dayOpenNum := len(openOds)
	openList := make([]*ormo.InOutOrder, 0, len(openOds))
	for _, od := range openOds {
		openList = append(openList, od)
	}
	lock.Unlock()
	nowMS := h.nowMS()
	conv := h.deps.BaseConv(acc, openList)
	dayOpenPft, fxMissing := dayPnL(openList, conv, func(*ormo.InOutOrder) int64 { return nowMS })

	// Orders finished on the current trading day of their instrument (not the UTC day)
	taskId := h.taskID(acc)
	dayDoneNum := 0
	dayDonePft := float64(0)
	if taskId > 0 {
		sess, conn, err := h.orderConn(false)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		orders, err := sess.GetOrders(ormo.GetOrdersArgs{
			TaskID:      taskId,
			Status:      2, // 已完成状态
			CloseAfter:  nowMS - tradingDayLookbackMS,
			CloseBefore: nowMS,
		})
		if err != nil {
			return nil, err
		}
		var today []*ormo.InOutOrder
		for _, od := range orders {
			if onCurrentTradingDay(h.orderCalendar(od), od.RealExitMS(), nowMS) {
				today = append(today, od)
			}
		}
		var doneMissing []string
		dayDonePft, doneMissing = dayPnL(today, h.deps.BaseConv(acc, today), func(od *ormo.InOutOrder) int64 { return od.RealExitMS() })
		fxMissing = addMissingCurrencies(fxMissing, doneMissing...)
		dayDoneNum = len(today)
	}
	res := fiber.Map{
		"running":    taskId > 0,
		"dayDoneNum": dayDoneNum,
		"dayDonePft": dayDonePft,
		"dayOpenNum": dayOpenNum,
		"dayOpenPft": dayOpenPft,
	}
	if len(fxMissing) > 0 {
		// profits are in the base currency; these currencies have no rate and are not in the sums
		res["fxUnavailable"] = fxMissing
	}
	return res, nil
}

func (h *apiHandlers) getStatistics(c *fiber.Ctx) error {
	return wrapAccount(c, func(acc string) error {
		res, err := h.statisticsCore(c.UserContext(), acc)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

func (h *apiHandlers) statisticsCore(ctx context.Context, acc string) (map[string]any, error) {
	sess, conn, err := h.orderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	taskId := h.taskID(acc)
	orders, err := sess.GetOrders(ormo.GetOrdersArgs{
		TaskID: taskId,
	})
	if err != nil {
		return nil, err
	}
	_, _, backed, _ := h.executionAccount(acc)
	var wallets *biz.BanWallets
	if !backed {
		if h.unboundAccount(acc) {
			return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
		}
		if wallets = h.wallet(acc); wallets == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
		}
	}
	var totalDuration int64 // All order holding seconds 所有订单持仓秒数
	var profitSum, profitRateSum, totalCost float64
	var doneProfitSum, doneProfitRateSum, doneTotalCost float64
	var curMS = h.nowMS()
	var odNum, winNum, lossNum, doneNum int
	var winValue, lossValue float64
	var bestPair string
	var bestRate float64
	// profits are base currency amounts; a day is the trading day of the order's instrument
	conv := h.deps.BaseConv(acc, orders)
	var fxMissing []string
	dayPft := make(map[int32]float64) // trading date (YYYYMMDD) -> profit, 每日利润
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
			dayPft[ormo.TradingDate(h.orderCalendar(od), od.RealEnterMS(), false)] += pft
		}
	}
	dayKeys := utils.KeysOfMap(dayPft)
	slices.Sort(dayKeys)
	dayProfits := make([]float64, 0, len(dayKeys)) // Daily Profit 每日利润
	for _, key := range dayKeys {
		dayProfits = append(dayProfits, dayPft[key])
	}
	doneProfitMean := doneProfitSum / float64(max(1, doneNum))
	profitMean := profitSum / float64(max(1, odNum))
	profitFactor := winValue / max(1e-6, math.Abs(lossValue))
	winRate := float64(winNum) / float64(max(1, doneNum))

	firstEntMs, lastEntMs := int64(0), int64(0)
	if odNum > 0 {
		firstEntMs = orders[0].RealEnterMS()
		lastEntMs = orders[len(orders)-1].RealEnterMS()
	}

	expProfit, expRatio := utils.CalcExpectancy(dayProfits)
	var totalLegal float64
	if _, metrics, _, _ := h.executionAccount(acc); backed {
		totalLegal = metrics.Equity
	} else {
		if err := h.syncWallet(wallets, false); err != nil {
			log.Warn("refresh stale wallet fail", zap.String("acc", acc), zap.Error(err))
		}
		totalLegal = wallets.TotalLegal(nil, true)
	}
	initBalance := totalLegal - profitSum
	ddPct, ddVal, _, _, _, _ := utils.CalcMaxDrawDown(dayProfits, initBalance)

	jobs := h.jobs(acc)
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
	fxUnavailable := addMissingCurrencies(nil, fxMissing...)
	return map[string]any{
		"fxUnavailable":     fxUnavailable,
		"doneProfitMean":    doneProfitMean,
		"doneProfitPctMean": doneProfitRateSum / float64(max(1, doneNum)) * 100,
		"doneProfitSum":     doneProfitSum,
		"doneProfitPctSum":  doneProfitSum / max(1e-6, doneTotalCost) * 100,
		"allProfitMean":     profitMean,
		"allProfitPctMean":  profitRateSum / float64(max(1, odNum)) * 100,
		"allProfitSum":      profitSum,
		"allProfitPctSum":   profitSum / max(1e-6, totalCost) * 100,
		"orderNum":          odNum,
		"doneOrderNum":      doneNum,
		"firstOdTs":         firstEntMs / 1000,
		"lastOdTs":          lastEntMs / 1000,
		"avgDuration":       totalDuration / int64(max(1, odNum)),
		"bestPair":          bestPair,
		"bestProfitPct":     bestRate,
		"winNum":            winNum,
		"lossNum":           lossNum,
		"profitFactor":      profitFactor,
		"winRate":           winRate,
		"expectancy":        expProfit,
		"expectancyRatio":   expRatio,
		"maxDrawdownPct":    ddPct * 100,
		"maxDrawdownVal":    ddVal,
		"totalCost":         totalCost,
		"botStartMs":        h.startAt(),
		"runTfs":            utils.KeysOfMap(tfMap),
		"markets":           h.marketRefs(),
		"pairs":             utils.KeysOfMap(pairs),
	}, nil
}

func (h *apiHandlers) getOrders(c *fiber.Ctx) error {
	var data = new(botOrderArgs)
	if err := base.VerifyArg(c, data, base.ArgQuery); err != nil {
		return err
	}
	return wrapAccount(c, func(acc string) error {
		res, err := h.ordersCore(c.UserContext(), acc, *data)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

// dataOut is the {"data": ...} envelope of list reads.
type dataOut struct {
	Data any `json:"data"`
}

// ordersCore reads bot orders, exchange orders or exchange positions of an account.
func (h *apiHandlers) ordersCore(ctx context.Context, acc string, data botOrderArgs) (*dataOut, error) {
	switch data.Source {
	case "bot":
		orders, err := h.readBotOrders(ctx, acc, data, false)
		if err != nil {
			return nil, err
		}
		return &dataOut{Data: orders}, nil
	case "exchange":
		return h.exchangeOrdersCore(acc, data)
	case "position":
		return h.exchangePositionsCore(acc, data)
	}
	return nil, fiber.NewError(fiber.StatusBadRequest, "invalid source")
}

func (h *apiHandlers) exchangeOrdersCore(acc string, data botOrderArgs) (*dataOut, error) {
	if _, _, _, remote := h.executionAccount(acc); remote {
		return nil, errs.NewMsg(core.ErrBadConfig, errHubPrivateData)
	}
	if h.unboundAccount(acc) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(acc)
	if exgErr != nil {
		return nil, exgErr
	}
	orders, err := exchange.FetchOrders(data.Symbols, data.StartMs, data.Limit, map[string]interface{}{
		banexg.ParamAccount: acc,
	})
	if err != nil {
		return nil, err
	}
	algoOrders, err := exchange.FetchOrders(data.Symbols, data.StartMs, data.Limit, map[string]interface{}{
		banexg.ParamAccount:   acc,
		banexg.ParamAlgoOrder: true,
	})
	if err != nil {
		log.Error("fetch algo orders fail", zap.Error(err))
	} else {
		orders = append(orders, algoOrders...)
	}
	if data.Dirt != "" {
		filtered := make([]*banexg.Order, 0, len(orders))
		for _, od := range orders {
			if od.PositionSide != data.Dirt {
				continue
			}
			filtered = append(filtered, od)
		}
		orders = filtered
	}
	sort.Slice(orders, func(i, j int) bool {
		return orders[i].Timestamp > orders[j].Timestamp
	})
	return &dataOut{Data: orders}, nil
}

func (h *apiHandlers) exchangePositionsCore(acc string, data botOrderArgs) (*dataOut, error) {
	var symbols []string
	if data.Symbols != "" {
		symbols = strings.Split(data.Symbols, ",")
	}
	if _, _, _, remote := h.executionAccount(acc); remote {
		return nil, errs.NewMsg(core.ErrBadConfig, errHubPrivateData)
	}
	if h.unboundAccount(acc) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(acc)
	if exgErr != nil {
		return nil, exgErr
	}
	posList, err := exchange.FetchPositions(symbols, map[string]interface{}{
		banexg.ParamAccount: acc,
	})
	if err != nil {
		return nil, err
	}
	return &dataOut{Data: posList}, nil
}

func (h *apiHandlers) postCalcProfits(c *fiber.Ctx) error {
	return wrapAccount(c, func(acc string) error {
		openOds, lock := h.openOrders(acc)
		if lock == nil {
			return errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
		}
		if len(openOds) == 0 {
			return nil
		}
		lock.Lock()
		defer lock.Unlock()
		// each open order is priced on the data venue of its own market
		var markets []*exg.MarketCtx
		for _, od := range openOds {
			if market := h.deps.Symbols.MarketForSID(int32(od.Sid)); market != nil && !slices.Contains(markets, market) {
				markets = append(markets, market)
			}
		}
		prices := make(map[int32]float64)
		var points []com.PricePoint
		for _, market := range markets {
			items, err := banexg.LastPrices(market.DataExchange(), nil, market.Params(map[string]interface{}{
				banexg.ParamAccount: acc,
			}))
			if err != nil {
				return err
			}
			for _, it := range items {
				// the symbols of one venue belong to that venue's market
				if ins, resolveErr := h.deps.Symbols.ResolveExchange(market.DataExchange(), it.Symbol); resolveErr == nil && ins != nil {
					prices[ins.ID] = it.Price
					points = append(points, com.PricePoint{Ins: ins, Price: it.Price})
				}
			}
		}
		if h.deps.Market == nil || h.deps.Market.Prices == nil {
			return errs.NewMsg(core.ErrBadConfig, "runtime prices are required")
		}
		h.deps.Market.Prices.SetPricesAt(h.nowMS(), points, "")
		fails := make(map[string]bool)
		for _, od := range openOds {
			if price, ok := prices[int32(od.Sid)]; ok {
				od.UpdateProfits(price)
				if err := od.UpdateTrailing(price); err != nil {
					return err
				}
			} else {
				fails[od.Symbol] = true
			}
		}
		if len(fails) > 0 {
			failStr := utils.MapToStr(fails, false, 0)
			log.Warn("fetch latest prices fail", zap.String("for", failStr))
		}
		return nil
	})
}

func (h *apiHandlers) postExitOrder(c *fiber.Ctx) error {
	type ForceExitArgs struct {
		OrderID string `json:"orderId" validate:"required"`
	}
	var data = new(ForceExitArgs)
	if err := base.VerifyArg(c, data, base.ArgBody); err != nil {
		return err
	}

	return wrapAccount(c, func(acc string) error {
		var orderID int64
		all := data.OrderID == "all"
		if data.OrderID == "all" {
			orderID = 0
		} else {
			parsed, err := strconv.ParseInt(data.OrderID, 10, 64)
			if err != nil {
				return fiber.NewError(fiber.StatusBadRequest, "invalid order id")
			}
			orderID = parsed
		}
		if err := h.requireDashboardOrderManager(acc); err != nil {
			return err
		}
		res, err := h.remote.CloseOrders(biz.RemoteCommand{
			Source:      biz.RemoteSourceWeb,
			Actor:       strings.Clone(c.IP()),
			Account:     strings.Clone(acc),
			Idempotency: c.Get("Idempotency-Key"),
			OrderID:     orderID,
			All:         all,
			Confirmed:   true,
			ExitTag:     core.ExitTagUserExit,
		})
		var errMsg string
		if err != nil {
			errMsg = err.Short()
		}
		if res == nil {
			res = &biz.RemoteCommandResult{}
		}

		return c.JSON(fiber.Map{
			"closeNum":   res.CloseNum,
			"failNum":    res.FailNum,
			"idempotent": res.Idempotent,
			"errMsg":     errMsg,
		})
	})
}

func (h *apiHandlers) postCloseExgPos(c *fiber.Ctx) error {
	type CloseArgs struct {
		Symbol    string  `json:"symbol" validate:"required"`
		Side      string  `json:"side"`
		Amount    float64 `json:"amount"`
		OrderType string  `json:"orderType"`
		Price     float64 `json:"price"`
	}
	var data = new(CloseArgs)
	if err := base.VerifyArg(c, data, base.ArgBody); err != nil {
		return err
	}
	return wrapAccount(c, func(acc string) error {
		if _, _, backed, _ := h.executionAccount(acc); backed {
			return errs.NewMsg(core.ErrBadConfig, errExecutionOwnedPosition)
		}
		if h.unboundAccount(acc) {
			return errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
		}
		exchange, exgErr := h.accountExchange(acc)
		if exgErr != nil {
			return exgErr
		}
		doneNum := 0
		res, err := h.remote.Run(biz.RemoteCommand{
			Source:      biz.RemoteSourceWeb,
			Actor:       strings.Clone(c.IP()),
			Account:     strings.Clone(acc),
			Action:      biz.RemoteActionCloseOrder,
			Idempotency: c.Get("Idempotency-Key"),
			All:         data.Symbol == "all",
			Confirmed:   true,
			ExitTag:     core.ExitTagUserExit,
			ExecClose: func() (int, int, *errs.Error) {
				var reqs []*CloseArgs
				if data.Symbol == "all" {
					posList, err := exchange.FetchPositions(nil, map[string]interface{}{
						banexg.ParamAccount: acc,
					})
					if err != nil {
						return 0, 0, err
					}
					for _, p := range posList {
						reqs = append(reqs, &CloseArgs{
							Symbol:    p.Symbol,
							Side:      p.Side,
							Amount:    p.Contracts,
							OrderType: banexg.OdTypeMarket,
						})
					}
				} else {
					reqs = append(reqs, data)
				}
				closeNum := 0
				for _, q := range reqs {
					side := "sell"
					if q.Side == "short" {
						side = "buy"
					}
					params := map[string]interface{}{
						banexg.ParamAccount:       acc,
						banexg.ParamClientOrderId: fmt.Sprintf("bandash_%v", rand.Intn(1000)),
					}
					if h.symbolIsContract(q.Symbol) {
						params[banexg.ParamPositionSide] = strings.ToUpper(q.Side)
					}
					odType, postOnly := core.VenueOrderType(q.OrderType)
					if postOnly {
						params[banexg.ParamPostOnly] = true
					}
					res, err := exchange.CreateOrder(q.Symbol, odType, side, q.Amount, q.Price, params)
					if err != nil {
						return closeNum, 0, err
					}
					if res.ID != "" {
						closeNum += 1
						if res.Filled == res.Amount {
							doneNum += 1
						}
					}
				}
				return closeNum, 0, nil
			},
		})
		if err != nil {
			if res == nil {
				res = &biz.RemoteCommandResult{}
			}
			return err
		}
		return c.JSON(fiber.Map{
			"closeNum":   res.CloseNum,
			"doneNum":    doneNum,
			"idempotent": res.Idempotent,
		})
	})
}

// incomesArgs are the arguments of the exchange income history read.
type incomesArgs struct {
	InType    string `json:"intype" query:"intype" validate:"required"`
	Symbol    string `json:"symbol" query:"symbol"`
	StartTime int64  `json:"startTime" query:"startTime"`
	Limit     int    `json:"limit" query:"limit" validate:"gte=0,lte=1000"`
}

func (h *apiHandlers) getIncomes(c *fiber.Ctx) error {
	var data = new(incomesArgs)
	if err := base.VerifyArg(c, data, base.ArgQuery); err != nil {
		return err
	}
	return wrapAccount(c, func(acc string) error {
		res, err := h.incomesCore(c.UserContext(), acc, *data)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

func (h *apiHandlers) incomesCore(_ context.Context, acc string, data incomesArgs) (*dataOut, error) {
	if _, _, _, remote := h.executionAccount(acc); remote {
		return nil, errs.NewMsg(core.ErrBadConfig, errHubPrivateData)
	}
	if h.unboundAccount(acc) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(acc)
	if exgErr != nil {
		return nil, exgErr
	}
	items, err := exchange.FetchIncomeHistory(data.InType, data.Symbol, data.StartTime, data.Limit, map[string]interface{}{
		banexg.ParamAccount: acc,
	})
	if err != nil {
		return nil, err
	}
	return &dataOut{Data: items}, nil
}

func (h *apiHandlers) postDelayEntry(c *fiber.Ctx) error {
	type DelayArgs struct {
		Secs float64 `json:"secs"`
	}
	var data = new(DelayArgs)
	if err := base.VerifyArg(c, data, base.ArgBody); err != nil {
		return err
	}
	return wrapAccount(c, func(acc string) error {
		untilMS := h.nowMS() + int64(data.Secs*1000)
		res, err := h.remote.Run(biz.RemoteCommand{
			Source:      biz.RemoteSourceWeb,
			Actor:       strings.Clone(c.IP()),
			Account:     strings.Clone(acc),
			Action:      biz.RemoteActionTradingSwitch,
			Idempotency: c.Get("Idempotency-Key"),
			UntilMS:     untilMS,
		})
		if err != nil {
			return err
		}
		return c.JSON(fiber.Map{
			"allowTradeAt": res.UntilMS,
			"idempotent":   res.Idempotent,
		})
	})
}

func (h *apiHandlers) getConfig(c *fiber.Ctx) error {
	data, err := h.readConfig()
	if err != nil {
		return err
	}
	return c.SendString(string(data))
}

func (h *apiHandlers) getStratJobs(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		result, err := h.readStratJobs(c.UserContext(), account)
		if err != nil {
			return err
		}
		return c.JSON(result)
	})
}

// taskPairsArgs is a time range, in milliseconds, of pair statistics.
type taskPairsArgs struct {
	Start int64 `json:"start" query:"start"`
	Stop  int64 `json:"stop" query:"stop"`
}

type taskPairsOut struct {
	Pairs any `json:"pairs"`
}

func (h *apiHandlers) getTaskPairs(c *fiber.Ctx) error {
	var data = new(taskPairsArgs)
	if err_ := base.VerifyArg(c, data, base.ArgQuery); err_ != nil {
		return err_
	}
	return wrapAccount(c, func(acc string) error {
		res, err := h.taskPairsCore(c.UserContext(), acc, *data)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

func (h *apiHandlers) taskPairsCore(ctx context.Context, acc string, data taskPairsArgs) (*taskPairsOut, error) {
	sess, conn, err := h.orderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	taskId := h.taskID(acc)
	if data.Stop == 0 {
		data.Stop = math.MaxInt64
	}
	pairs, pairsErr := sess.GetTaskPairs(ctx, ormo.GetTaskPairsParams{
		TaskID:    taskId,
		EnterAt:   data.Start,
		EnterAt_2: data.Stop,
	})
	if pairsErr != nil {
		return nil, pairsErr
	}
	return &taskPairsOut{Pairs: pairs}, nil
}

func (h *apiHandlers) getExsMap(c *fiber.Ctx) error {
	exsMap := h.symbolMap()
	if exsMap == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime symbols and core are required")
	}
	return c.JSON(fiber.Map{
		"data": base.SymbolViewMap(h.deps.Symbols, exsMap),
	})
}

type GroupItem struct {
	Key       string             `json:"key"`
	HoldHours float64            `json:"holdHours"`
	TotalCost float64            `json:"totalCost"`
	ProfitSum float64            `json:"profitSum"`
	ProfitPct float64            `json:"profitPct"`
	CloseNum  int                `json:"closeNum"`
	WinNum    int                `json:"winNum"`
	Orders    []*ormo.InOutOrder `json:"-"`
}

func (h *apiHandlers) displayLocation(zone string) (*time.Location, error) {
	if zone != "" {
		return (*config.Config)(nil).ResolveDisplayLocation(zone)
	}
	if h.deps != nil && h.deps.Config != nil {
		return h.deps.Config.Location(), nil
	}
	return btime.DisplayLocation(), nil
}

func performanceDate(timestamp int64, period string, location *time.Location) string {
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

func (h *apiHandlers) getPerformance(c *fiber.Ctx) error {
	var data = new(performanceArgs)
	if err_ := base.VerifyArg(c, data, base.ArgQuery); err_ != nil {
		return err_
	}
	location, locationErr := h.displayLocation(data.Timezone)
	if locationErr != nil {
		return errs.New(errs.CodeParamInvalid, locationErr)
	}
	if data.Start == 0 {
		data.Start = data.StartSecs * 1000
	}
	if data.Stop == 0 {
		data.Stop = data.StopSecs * 1000
	}
	return wrapAccount(c, func(account string) error {
		result, err := h.readPerformance(c.UserContext(), account, *data, location, false)
		if err != nil {
			return err
		}
		return c.JSON(result)
	})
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

type GroupSta struct {
	*GroupItem
	Nums    []int `json:"nums"`
	MinTime int64 `json:"minTime"`
	MaxTime int64 `json:"maxTime"`
}

// groupStaArgs filters the closed orders of a grouped profit statistic.
type groupStaArgs struct {
	Symbol    string `json:"symbol" query:"symbol"`
	Strategy  string `json:"strategy" query:"strategy"`
	EnterTag  string `json:"enterTag" query:"enterTag"`
	ExitTag   string `json:"exitTag" query:"exitTag"`
	GroupBy   string `json:"groupBy" query:"groupBy"`
	StartTime string `json:"startTime" query:"startTime"`
	EndTime   string `json:"endTime" query:"endTime"`
	Timezone  string `json:"timezone" query:"timezone"`
}

func (h *apiHandlers) getGroupSta(c *fiber.Ctx) error {
	var data = new(groupStaArgs)
	if err_ := base.VerifyArg(c, data, base.ArgQuery); err_ != nil {
		return err_
	}
	// a malformed window is the caller's mistake whichever account asked
	if _, _, err := h.groupStaWindow(*data); err != nil {
		return err
	}
	return wrapAccount(c, func(acc string) error {
		res, err := h.groupStaCore(c.UserContext(), acc, *data)
		if err != nil {
			return err
		}
		return c.JSON(res)
	})
}

// groupStaWindow parses the time window of a group statistics request in its display timezone.
func (h *apiHandlers) groupStaWindow(data groupStaArgs) (startMS, endMS int64, err error) {
	location, locationErr := h.displayLocation(data.Timezone)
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

func (h *apiHandlers) groupStaCore(_ context.Context, acc string, data groupStaArgs) (*dataOut, error) {
	startMS, endMS, windowErr := h.groupStaWindow(data)
	if windowErr != nil {
		return nil, windowErr
	}
	sess, conn, err := h.orderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	taskId := h.taskID(acc)
	var symbols []string
	if data.Symbol != "" {
		symbols = strings.Split(data.Symbol, ",")
	}
	orders, err := sess.GetOrders(ormo.GetOrdersArgs{
		TaskID:      taskId,
		Strategy:    data.Strategy,
		Pairs:       symbols,
		CloseAfter:  startMS,
		CloseBefore: endMS,
		EnterTag:    data.EnterTag,
		ExitTag:     data.ExitTag,
	})
	if err != nil {
		return nil, err
	}
	groups := groupOrders(orders, func(od *ormo.InOutOrder) string {
		if data.GroupBy == "strategy" {
			return od.Strategy
		} else if data.GroupBy == "enterTag" {
			return fmt.Sprintf("%v:%v", od.Strategy, od.EnterTag)
		} else if data.GroupBy == "exitTag" {
			return fmt.Sprintf("%v:%v", od.Strategy, od.ExitTag)
		}
		return od.Symbol
	})
	staList := make([]*GroupSta, 0, len(groups))
	for _, g := range groups {
		odNums, minTime, maxTime := opt.SampleOdNums(g.Orders, 300)
		staList = append(staList, &GroupSta{
			GroupItem: g,
			Nums:      odNums,
			MinTime:   minTime,
			MaxTime:   maxTime,
		})
	}
	return &dataOut{Data: staList}, nil
}

// downloadStartArgs request an exchange statement for a date range.
type downloadStartArgs struct {
	StartTime string `json:"startTime" validate:"required"`
	EndTime   string `json:"endTime" validate:"required"`
	Source    string `json:"source" validate:"required"`
	Timezone  string `json:"timezone"`
}

// downloadReadArgs identify a statement requested earlier.
type downloadReadArgs struct {
	ID     string `json:"id" query:"id" validate:"required"`
	Source string `json:"source" query:"source" validate:"required"`
}

func (h *apiHandlers) postStartDownTrade(c *fiber.Ctx) error {
	var data = new(downloadStartArgs)
	if err_ := base.VerifyArg(c, data, base.ArgBody); err_ != nil {
		return err_
	}
	// a malformed range is the caller's mistake whichever account asked
	if _, _, err := h.downloadWindow(*data); err != nil {
		return err
	}
	return wrapAccount(c, func(acc string) error {
		res, err := h.startDownTradeCore(c.UserContext(), acc, *data)
		if err != nil {
			return err
		}
		return c.Type("json").SendString(string(res))
	})
}

// downloadWindow parses the statement range of a download request in its display timezone.
func (h *apiHandlers) downloadWindow(data downloadStartArgs) (startMS, endMS int64, err error) {
	location, locationErr := h.displayLocation(data.Timezone)
	if locationErr != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, locationErr)
	}
	if startMS, err = btime.ParseTimeMSInLocation(data.StartTime, location); err != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, err)
	}
	if endMS, err = btime.ParseTimeMSInLocation(data.EndTime, location); err != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, err)
	}
	return startMS, endMS, nil
}

func (h *apiHandlers) startDownTradeCore(_ context.Context, acc string, data downloadStartArgs) (json.RawMessage, error) {
	startMS, endMS, windowErr := h.downloadWindow(data)
	if windowErr != nil {
		return nil, windowErr
	}
	if _, _, _, remote := h.executionAccount(acc); remote {
		return nil, errs.NewMsg(core.ErrBadConfig, errHubPrivateData)
	}
	if h.unboundAccount(acc) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(acc)
	if exgErr != nil {
		return nil, exgErr
	}
	rsp, err := exg.StartAccountDownload(exchange, data.Source, acc, startMS, endMS, h.nowMS())
	if err != nil {
		return nil, err
	}
	return json.RawMessage(rsp.Content), nil
}

func (h *apiHandlers) getDownTrade(c *fiber.Ctx) error {
	var data = new(downloadReadArgs)
	if err_ := base.VerifyArg(c, data, base.ArgQuery); err_ != nil {
		return err_
	}
	return wrapAccount(c, func(acc string) error {
		res, err := h.downTradeCore(c.UserContext(), acc, *data)
		if err != nil {
			return err
		}
		return c.Type("json").SendString(string(res))
	})
}

func (h *apiHandlers) downTradeCore(_ context.Context, acc string, data downloadReadArgs) (json.RawMessage, error) {
	if _, _, _, remote := h.executionAccount(acc); remote {
		return nil, errs.NewMsg(core.ErrBadConfig, errHubPrivateData)
	}
	if h.unboundAccount(acc) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	exchange, exgErr := h.accountExchange(acc)
	if exgErr != nil {
		return nil, exgErr
	}
	rsp, err := exg.GetAccountDownload(exchange, data.Source, acc, data.ID, h.nowMS())
	if err != nil {
		return nil, err
	}
	return json.RawMessage(rsp.Content), nil
}

func (h *apiHandlers) getLog(c *fiber.Ctx) error {
	type LogArgs struct {
		End   int64 `query:"end"`                                // 结束位置坐标，0表示末尾
		Limit int64 `query:"limit" validate:"gte=0,lte=1048576"` // 读取字节数大小，最大1MiB
	}
	var args = new(LogArgs)
	if err_ := base.VerifyArg(c, args, base.ArgQuery); err_ != nil {
		return err_
	}
	data, pos, err := h.readLog(args.Limit, args.End)
	if err == errNoLogFile {
		return c.JSON(fiber.Map{"code": 400, "msg": "no log file"})
	}
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": string(data), "start": pos})
}

func (h *apiHandlers) getBotInfo(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		result, err := h.readBotInfo(c.UserContext(), account)
		if err != nil {
			return err
		}
		return c.JSON(result)
	})
}
