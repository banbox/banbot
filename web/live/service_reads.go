package live

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
	"go.uber.org/zap"
)

var errNoLogFile = errors.New("no log file")

func (h *apiHandlers) requireDashboardOrderManager(account string) *errs.Error {
	if h.runtime() && (h.deps.Trading == nil || h.deps.Trading.OrderManager(account) == nil) {
		return errs.NewMsg(core.ErrBadConfig, errNoOrderManager)
	}
	return nil
}

type botOrderArgs struct {
	StartMs   int64  `query:"startMs"`
	StopMs    int64  `query:"stopMs"`
	Limit     int    `query:"limit"`
	AfterID   int    `query:"afterId"`
	Symbols   string `query:"symbols"`
	Status    string `query:"status"`
	Dirt      string `query:"dirt"`
	Strategy  string `query:"strategy"`
	TimeFrame string `query:"timeFrame"`
	Source    string `query:"source" validate:"required"`
	EnterTag  string `query:"enterTag"`
	ExitTag   string `query:"exitTag"`
}

type botOrder struct {
	*ormo.InOutOrder
	CurPrice float64 `json:"curPrice"`
}

func (h *apiHandlers) readOrderDetail(account string, id int) (*botOrder, error) {
	orders, err := h.readBotOrders(account, botOrderArgs{AfterID: -(id + 1), Limit: 1}, true)
	if err != nil {
		return nil, err
	}
	if len(orders) != 1 || orders[0].ID != int64(id) {
		return nil, fiber.ErrNotFound
	}
	return orders[0], nil
}

func (h *apiHandlers) readShutdownProgress(ctx context.Context, account string) map[string]any {
	journal, readOwner := h.lifecycleSources(account)
	result := map[string]any{"code": 200, "robot": journal.Snapshot()}
	if readOwner != nil {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if owner := readOwner(ctx); owner != nil {
			result["owner"] = owner
		}
	}
	return result
}

func (h *apiHandlers) readFactorDetails(ctx context.Context, account string) (factorDashboardState, error) {
	// The dashboard snapshot and pair callback are robot-wide. Require a
	// provable account binding before exposing them through MCP.
	if h.runtime() {
		if owner := h.deps.DefaultAccount; owner != "" {
			if owner != account {
				return factorDashboardState{}, fiber.ErrForbidden
			}
		} else if accounts := h.deps.AccountConfigs(); len(accounts) != 1 || accounts[account] == nil {
			return factorDashboardState{}, fiber.ErrForbidden
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	state := h.readFactorState(ctx)
	if state.Enabled && h.runtime() {
		if callback, ok := h.deps.Callbacks.(interface {
			DashboardFactorPairs() []runner.DashboardStrategyPairs
		}); ok {
			state.PairStates = callback.DashboardFactorPairs()
		}
	}
	return state, nil
}

func (h *apiHandlers) readBotOrders(acc string, data botOrderArgs, scoped bool) ([]*botOrder, error) {
	taskID := h.taskID(acc)
	var symbols []string
	if data.Symbols != "" {
		symbols = strings.Split(data.Symbols, ",")
	}
	var status = 0
	if data.Status == "open" || data.Status == "wait" || scoped && data.Status == "active" {
		status = 1
	} else if data.Status == "his" {
		status = 2
	}
	var odDirt = 0
	if data.Dirt == "long" {
		odDirt = core.OdDirtLong
	} else if data.Dirt == "short" {
		odDirt = core.OdDirtShort
	}
	query := ormo.GetOrdersArgs{
		TaskID:      taskID,
		Strategy:    data.Strategy,
		Pairs:       symbols,
		TimeFrame:   data.TimeFrame,
		Status:      status,
		Dirt:        odDirt,
		CloseAfter:  data.StartMs,
		CloseBefore: data.StopMs,
		Limit:       data.Limit,
		AfterID:     data.AfterID,
		EnterTag:    data.EnterTag,
		ExitTag:     data.ExitTag,
	}
	// A nonpositive task ID does not identify this account's history.
	var orders []*ormo.InOutOrder
	if !scoped || taskID > 0 {
		sess, conn, openErr := h.orderConn(false)
		if openErr != nil {
			return nil, openErr
		}
		defer conn.Close()
		var err *errs.Error
		orders, err = sess.GetOrders(query)
		if err != nil {
			return nil, err
		}
	}
	// An execution-backed runtime stores closed orders only; its open orders
	// are projections of the account ledger held in memory. They are listed
	// from copies because pricing below updates the order it is given.
	if (h.orderReadExecutionBacked(acc) || scoped && taskID <= 0) && status != 2 {
		if open, lock := h.openOrders(acc); open != nil {
			lock.Lock()
			for _, od := range open {
				if od == nil || od.Status >= ormo.InOutStatusFullExit ||
					data.Strategy != "" && od.Strategy != data.Strategy ||
					data.TimeFrame != "" && od.Timeframe != data.TimeFrame ||
					data.EnterTag != "" && od.EnterTag != data.EnterTag ||
					len(symbols) > 0 && !slices.Contains(symbols, od.Symbol) ||
					odDirt == core.OdDirtLong && od.Short || odDirt == core.OdDirtShort && !od.Short {
					continue
				}
				orders = append(orders, od.Clone())
			}
			lock.Unlock()
		}
	}
	odList := make([]*botOrder, 0, len(orders))
	minStatus, maxStatus := int64(ormo.InOutStatusInit), int64(ormo.InOutStatusDelete)
	if data.Status == "open" {
		minStatus = ormo.InOutStatusPartEnter
		maxStatus = ormo.InOutStatusPartExit
	} else if data.Status == "wait" {
		minStatus = ormo.InOutStatusInit
		maxStatus = ormo.InOutStatusInit
	}
	for _, od := range orders {
		if od.Status < minStatus || od.Status > maxStatus {
			continue
		}
		price := float64(0)
		if od.Status >= ormo.InOutStatusFullExit && od.Exit != nil && od.Exit.Average > 0 {
			// A closed order is final: its stored profit must not be re-marked
			// at the current price (a market exit has no limit price to fall
			// back on, so the branch below used to do exactly that).
			price = od.Exit.Average
		} else if od.ExitTag != "" && od.Exit != nil && od.Exit.Price > 0 {
			price = od.Exit.Price
		} else {
			price = h.price(od.Symbol)
			if price > 0 {
				od.UpdateProfits(price)
				if !scoped {
					if err := od.UpdateTrailing(price); err != nil {
						return nil, err
					}
				}
			}
		}
		od.NanInfTo(0)
		if h.gatewayRead {
			// Order info is an open-ended strategy metadata map.
			od.Info = nil
		}
		odList = append(odList, &botOrder{
			InOutOrder: od,
			CurPrice:   price,
		})
	}
	if scoped {
		// Merge ledger projections and history in ID order before limiting the page.
		sort.SliceStable(odList, func(i, j int) bool { return odList[i].ID > odList[j].ID })
		odList = slices.DeleteFunc(odList, func(od *botOrder) bool {
			return data.AfterID < 0 && od.ID >= -int64(data.AfterID)
		})
		odList = slices.CompactFunc(odList, func(a, b *botOrder) bool { return a.ID == b.ID })
		return odList[:min(len(odList), data.Limit)], nil
	}
	sort.Slice(odList, func(i, j int) bool {
		return odList[i].RealEnterMS() > odList[j].RealEnterMS()
	})
	return odList, nil
}

func executionBalanceData(currency string, metrics strat.AccountMetrics) (map[string]any, error) {
	if !metrics.Valid {
		return nil, errs.NewMsg(core.ErrRunTime, "execution account balance is unavailable")
	}
	return map[string]any{
		"items": []map[string]interface{}{{
			"symbol":     currency,
			"total":      metrics.Equity,
			"upol":       0.0,
			"free":       metrics.Available,
			"used":       metrics.Equity - metrics.Available,
			"total_fiat": metrics.Equity,
		}},
		"total": metrics.Equity,
	}, nil
}

func (h *apiHandlers) readBalance(account string) (map[string]any, error) {
	if h.gatewayRead {
		ctx, cancel := h.dashboardContext()
		defer cancel()
		ledger := h.readDashboardLedger(ctx, true)
		if ledger.Mode != "" {
			return executionBalanceData(ledger.Currency, h.gatewayExecutionMetrics(ledger.Snapshot))
		}
		wallet := h.deps.Trading.LookupWallet(account)
		if wallet == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "wallet snapshot is unavailable")
		}
		return h.walletBalance(wallet), nil
	}
	if currency, metrics, backed, _ := h.executionAccount(account); backed {
		return executionBalanceData(currency, metrics)
	}
	if h.unboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, errNoAccountBinding)
	}
	wallet := h.wallet(account)
	if wallet == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
	}
	// 余额长时间未拉取时，先同步最新余额再展示
	if err := h.syncWallet(wallet, false); err != nil {
		log.Warn("refresh stale wallet fail", zap.String("acc", account), zap.Error(err))
	}
	return h.walletBalance(wallet), nil
}

func (h *apiHandlers) walletBalance(wallet *biz.BanWallets) map[string]any {
	return map[string]any{
		"items": h.walletItems(wallet),
		"total": wallet.FiatValue(true),
	}
}

func (h *apiHandlers) readConfig() ([]byte, error) {
	// 因在线更新配置有很多限制，大多数配置无法即刻生效，故暂不提供在线修改
	cfg := h.configView()
	if cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime configuration is required")
	}
	data, err := cfg.Desensitize().DumpYaml()
	if err != nil {
		return nil, err
	}
	return data, nil
}

func (h *apiHandlers) readStratJobs(acc string) (map[string]any, error) {
	type JobItem struct {
		Pair      string  `json:"pair"`
		Strategy  string  `json:"strategy"`
		TF        string  `json:"tf"`
		Price     float64 `json:"price"`
		OdNum     int     `json:"odNum"`
		LastBarMS int64   `json:"lastBarMS"`
	}
	jobs := h.jobs(acc)
	versions := h.strategyVersions()
	if h.gatewayRead {
		accountVersions := make(map[string]int)
		for _, members := range jobs {
			for name := range members {
				if version, ok := versions[name]; ok {
					accountVersions[name] = version
				}
			}
		}
		versions = accountVersions
	}
	items := make([]*JobItem, 0, len(jobs))
	openOds, lock := h.openOrders(acc)
	if lock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	lock.Lock()
	defer lock.Unlock()
	for pairTF, jobMap := range jobs {
		arr := strings.Split(pairTF, "_")
		if len(arr) < 2 {
			continue
		}
		price := h.price(arr[0])
		for stgName, job := range jobMap {
			var odNum = 0
			for _, od := range openOds {
				if od.Symbol == arr[0] && od.Timeframe == arr[1] && od.Strategy == stgName {
					odNum += 1
				}
			}
			item := &JobItem{
				Pair:      arr[0],
				TF:        arr[1],
				Strategy:  stgName,
				Price:     price,
				OdNum:     odNum,
				LastBarMS: job.LastBarEndMS(),
			}
			items = append(items, item)
		}
	}
	return map[string]any{
		"jobs":   items,
		"strats": versions,
	}, nil
}

func (h *apiHandlers) readPerformance(acc string, data performanceArgs, location *time.Location, requireTask bool) (map[string]any, error) {
	taskID := h.taskID(acc)
	if requireTask && taskID <= 0 {
		return map[string]any{"items": []*GroupItem{}, "enters": []*GroupItem{}, "exits": []*GroupItem{}}, nil
	}
	sess, conn, err := h.orderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	orders, err := sess.GetOrders(ormo.GetOrdersArgs{
		TaskID:      taskID,
		Pairs:       data.Pairs,
		Status:      2,
		CloseAfter:  data.Start,
		CloseBefore: data.Stop,
	})
	if err != nil {
		return nil, err
	}
	var odKey func(od *ormo.InOutOrder) string
	switch data.GroupBy {
	case "symbol":
		odKey = func(od *ormo.InOutOrder) string {
			return od.Symbol
		}
	case "month", "week", "day":
		odKey = func(od *ormo.InOutOrder) string {
			return performanceDate(od.RealEnterMS(), data.GroupBy, location)
		}
	default:
		return map[string]any{"code": 400, "msg": "unsupport group type: " + data.GroupBy}, nil
	}
	res := groupOrders(orders, odKey)
	enterTags := groupOrders(orders, func(od *ormo.InOutOrder) string {
		return od.EnterTag
	})
	exitTags := groupOrders(orders, func(od *ormo.InOutOrder) string {
		return od.ExitTag
	})
	return map[string]any{"items": res, "enters": enterTags, "exits": exitTags}, nil
}

type performanceArgs struct {
	GroupBy   string   `query:"groupBy"`
	Pairs     []string `query:"pairs"`
	Start     int64    `query:"start"`
	Stop      int64    `query:"stop"`
	StartSecs int64    `query:"startSecs"`
	StopSecs  int64    `query:"stopSecs"`
	Timezone  string   `query:"timezone"`
	Limit     int      `query:"limit"`
}

func (h *apiHandlers) readLog(limit, end int64) ([]byte, int64, error) {
	logFile := log.LogFilePath()
	if h.runtime() {
		logFile = ""
		if h.deps.Core != nil {
			logFile = h.deps.Core.LogFile
		}
	} else if config.Args != nil && config.Args.Logfile != "" {
		logFile = config.Args.Logfile
	}
	if logFile == "" {
		return nil, 0, errNoLogFile
	}
	return utils.ReadFileTail(logFile, limit, end)
}

func (h *apiHandlers) readBotInfo(account string) (map[string]any, error) {
	percent, err := cpu.Percent(time.Second, false)
	if err != nil {
		return nil, err
	}
	v, err := mem.VirtualMemory()
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"cpuPct":       percent[0],
		"ramPct":       v.UsedPercent,
		"lastProcess":  h.lastProcessMS(),
		"env":          h.runEnv(),
		"allowTradeAt": h.noEnterUntil(account),
	}, nil
}
