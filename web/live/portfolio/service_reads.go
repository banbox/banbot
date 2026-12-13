package portfolio

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"

	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/fsx"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
	"go.uber.org/zap"
)

var ErrNoLogFile = errors.New("no log file")

func (h *Portfolio) RequireDashboardOrderManager(account string) *errs.Error {
	if h.Deps.Trading == nil || h.Deps.Trading.OrderManager(account) == nil {
		return errs.NewMsg(core.ErrBadConfig, common.ErrNoOrderManager)
	}
	return nil
}

// botOrderArgs filters a read of bot orders (see readBotOrders). AfterID counts like the order table: positive
// means after that ID, negative means before.
type BotOrderArgs struct {
	StartMs   int64
	StopMs    int64
	Limit     int
	AfterID   int
	Symbols   string
	Status    string
	Dirt      string
	Strategy  string
	TimeFrame string
	EnterTag  string
	ExitTag   string
}

type BotOrder struct {
	*ormo.InOutOrder
	CurPrice float64 `json:"curPrice"`
}

func (h *Portfolio) ReadOrderDetail(ctx context.Context, account string, id int) (*BotOrder, error) {
	orders, err := h.ReadBotOrders(ctx, account, BotOrderArgs{AfterID: -(id + 1), Limit: 1}, true)
	if err != nil {
		return nil, err
	}
	if len(orders) != 1 || orders[0].ID != int64(id) {
		return nil, fiber.ErrNotFound
	}
	return orders[0], nil
}

func (h *Portfolio) ReadShutdownProgress(ctx context.Context, account string) *ShutdownProgress {
	journal, readOwner := h.LifecycleSources(account)
	result := &ShutdownProgress{Robot: journal.Snapshot()}
	if readOwner != nil {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		result.Owner = readOwner(ctx)
	}
	return result
}

func (h *Portfolio) ReadFactorDetails(ctx context.Context, account string, includePairs bool) (FactorDashboardState, error) {
	// The dashboard snapshot and pair callback are robot-wide. Require a
	// provable account binding before exposing them through MCP.
	if owner := h.Deps.DefaultAccount; owner != "" {
		if owner != account {
			return FactorDashboardState{}, fiber.ErrForbidden
		}
	} else if accounts := h.Deps.AccountConfigs(); len(accounts) != 1 || accounts[account] == nil {
		return FactorDashboardState{}, fiber.ErrForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	state := h.readFactorState(ctx)
	if state.Enabled && includePairs {
		if callback, ok := h.Deps.Callbacks.(interface {
			DashboardFactorPairs() []runner.DashboardStrategyPairs
		}); ok {
			state.PairStates = callback.DashboardFactorPairs()
		}
	}
	return state, nil
}

func (h *Portfolio) ReadBotOrders(ctx context.Context, acc string, data BotOrderArgs, scoped bool) ([]*BotOrder, error) {
	taskID := h.TaskID(acc)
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
		sess, conn, openErr := h.OrderReadConn(ctx)
		if openErr != nil {
			return nil, openErr
		}
		defer conn.Close()
		var err *errs.Error
		orders, err = sess.GetOrdersContext(ctx, query)
		if err != nil {
			return nil, err
		}
	}
	// An execution-backed runtime stores closed orders only; its open orders
	// are projections of the account ledger held in memory. They are listed
	// from copies because pricing below updates the order it is given.
	if (h.OrderReadExecutionBacked(acc) || scoped && taskID <= 0) && status != 2 {
		if open, lock := h.OpenOrders(acc); open != nil {
			lock.Lock()
			for _, od := range open {
				if err := ctx.Err(); err != nil {
					lock.Unlock()
					return nil, err
				}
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
	odList := make([]*BotOrder, 0, len(orders))
	minStatus, maxStatus := int64(ormo.InOutStatusInit), int64(ormo.InOutStatusDelete)
	if data.Status == "open" {
		minStatus = ormo.InOutStatusPartEnter
		maxStatus = ormo.InOutStatusPartExit
	} else if data.Status == "wait" {
		minStatus = ormo.InOutStatusInit
		maxStatus = ormo.InOutStatusInit
	}
	for _, od := range orders {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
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
			price = h.PriceSid(int32(od.Sid))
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
		if h.GatewayRead {
			// Order info is an open-ended strategy metadata map.
			od.Info = nil
		}
		odList = append(odList, &BotOrder{
			InOutOrder: od,
			CurPrice:   price,
		})
	}
	if scoped {
		// Merge ledger projections and history in ID order before limiting the page.
		sort.SliceStable(odList, func(i, j int) bool { return odList[i].ID > odList[j].ID })
		odList = slices.DeleteFunc(odList, func(od *BotOrder) bool {
			return data.AfterID < 0 && od.ID >= -int64(data.AfterID)
		})
		odList = slices.CompactFunc(odList, func(a, b *BotOrder) bool { return a.ID == b.ID })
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

func (h *Portfolio) ReadBalance(ctx context.Context, account string) (map[string]any, error) {
	if h.GatewayRead {
		ledger := h.ReadDashboardLedger(ctx, true)
		if ledger.Mode != "" {
			data, err := executionBalanceData(ledger.Currency, h.GatewayExecutionMetrics(ledger.Snapshot))
			if err == nil && ledger.Snapshot != nil {
				data["items"] = executionCashItems(data, exacct.SnapshotAccountView(*ledger.Snapshot, nil), h.GatewayExecutionMetrics(ledger.Snapshot))
			}
			return data, err
		}
		wallet := h.Deps.Trading.LookupWallet(account)
		if wallet == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "wallet snapshot is unavailable")
		}
		return h.WalletBalance(wallet), nil
	}
	if currency, metrics, backed, _ := h.ExecutionAccount(account); backed {
		data, err := executionBalanceData(currency, metrics)
		if err != nil {
			return nil, err
		}
		// per-currency cash of the execution ledger; the settlement row stays when the ledger is unreadable
		if snapshot, snapErr := h.readAccountSnapshot(ctx, account); snapErr == nil {
			data["items"] = executionCashItems(data, snapshot.AccountView, metrics)
		} else {
			log.Warn("execution account cash unavailable", zap.String("account", account), zap.Error(snapErr))
		}
		return data, nil
	}
	if h.UnboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
	}
	wallet := h.Wallet(account)
	if wallet == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
	}
	// 余额长时间未拉取时，先同步最新余额再展示
	if err := h.SyncWallet(wallet, false); err != nil {
		log.Warn("refresh stale wallet fail", zap.String("account", account), zap.Error(err))
	}
	return h.WalletBalance(wallet), nil
}

// executionCashItems are the balance items of an execution account: one per currency of its ledger, or the
// settlement row of data when the ledger holds no cash.
func executionCashItems(data map[string]any, view ledger.AccountView, metrics strat.AccountMetrics) any {
	if metrics.Valid {
		impliedBaseMargin(&view, metrics.Available)
	}
	if items := balanceItems(view); len(items) > 0 {
		return items
	}
	return data["items"]
}

func (h *Portfolio) WalletBalance(wallet *acct.VenueBalances) map[string]any {
	if view := wallet.AccountView(); view != nil {
		// a simulated account: per-currency cash straight from its ledger
		total := wallet.FiatValue(true)
		if view.Equity != nil {
			total = *view.Equity
		}
		return map[string]any{"items": balanceItems(*view), "total": total}
	}
	return map[string]any{
		"items": h.walletItems(wallet),
		"total": wallet.FiatValue(true),
	}
}

func (h *Portfolio) ReadConfig() ([]byte, error) {
	// 因在线更新配置有很多限制，大多数配置无法即刻生效，故暂不提供在线修改
	cfg := h.ConfigView()
	if cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime configuration is required")
	}
	data, err := cfg.Desensitize().DumpYaml()
	if err != nil {
		return nil, err
	}
	return data, nil
}

// stratJobItem is one strategy task of an account.
type stratJobItem struct {
	Pair      string  `json:"pair"`
	Strategy  string  `json:"strategy"`
	TF        string  `json:"tf"`
	Price     float64 `json:"price"`
	OdNum     int     `json:"odNum"`
	LastBarMS int64   `json:"lastBarMS"`
}

// stratJobs are the strategy tasks of an account with the loaded strategy versions.
type stratJobs struct {
	Jobs   []*stratJobItem `json:"jobs"`
	Strats map[string]int  `json:"strats"`
}

func (h *Portfolio) readStratJobs(ctx context.Context, acc string) (*stratJobs, error) {
	jobs := h.Jobs(acc)
	versions := h.StrategyVersions()
	accountVersions := make(map[string]int)
	items := make([]*stratJobItem, 0, len(jobs))
	openOds, lock := h.OpenOrders(acc)
	if lock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	type orderKey struct{ symbol, timeframe, strategy string }
	counts := make(map[orderKey]int)
	lock.Lock()
	for _, od := range openOds {
		if err := ctx.Err(); err != nil {
			lock.Unlock()
			return nil, err
		}
		if od != nil {
			counts[orderKey{od.Symbol, od.Timeframe, od.Strategy}]++
		}
	}
	lock.Unlock()
	for pairTF, jobMap := range jobs {
		arr := strings.SplitN(pairTF, "_", 3)
		var price float64
		if len(arr) >= 2 {
			price = h.Price(arr[0])
		}
		for stgName, job := range jobMap {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if h.GatewayRead {
				if version, ok := versions[stgName]; ok {
					accountVersions[stgName] = version
				}
			}
			if len(arr) < 2 {
				continue
			}
			item := &stratJobItem{
				Pair:      arr[0],
				TF:        arr[1],
				Strategy:  stgName,
				Price:     price,
				OdNum:     counts[orderKey{arr[0], arr[1], stgName}],
				LastBarMS: engine.Of(job).LastBarEndMS(),
			}
			items = append(items, item)
		}
	}
	if h.GatewayRead {
		versions = accountVersions
	}
	return &stratJobs{Jobs: items, Strats: versions}, nil
}

// performance is the closed-order profit grouped by the requested key, with the entry and exit tag groups.
type performance struct {
	Items  []*GroupItem `json:"items"`
	Enters []*GroupItem `json:"enters"`
	Exits  []*GroupItem `json:"exits"`
}

func (h *Portfolio) readPerformance(ctx context.Context, acc string, data performanceArgs, location *time.Location, requireTask bool) (*performance, error) {
	taskID := h.TaskID(acc)
	if requireTask && taskID <= 0 {
		return &performance{Items: []*GroupItem{}, Enters: []*GroupItem{}, Exits: []*GroupItem{}}, nil
	}
	sess, conn, err := h.OrderReadConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	query := ormo.GetOrdersArgs{
		TaskID:      taskID,
		Pairs:       data.Pairs,
		Status:      2,
		CloseAfter:  data.Start,
		CloseBefore: data.Stop,
	}
	if h.GatewayRead {
		query.MaxRows = gateway.MaxPerformanceRows
	}
	orders, err := sess.GetOrdersContext(ctx, query)
	if err != nil {
		if errors.Is(err, ormo.ErrOrderReadLimit) {
			return nil, gateway.PerformanceRowLimitError()
		}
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
			return PerformanceDate(od.RealEnterMS(), data.GroupBy, location)
		}
	default:
		return nil, op.Invalid("group_by", "unsupported group type: "+data.GroupBy)
	}
	res := groupOrders(orders, odKey)
	enterTags := groupOrders(orders, func(od *ormo.InOutOrder) string {
		return od.EnterTag
	})
	exitTags := groupOrders(orders, func(od *ormo.InOutOrder) string {
		return od.ExitTag
	})
	return &performance{Items: res, Enters: enterTags, Exits: exitTags}, nil
}

type performanceArgs struct {
	GroupBy string
	Pairs   []string
	Start   int64
	Stop    int64
}

func (h *Portfolio) ReadLog(limit, end int64) ([]byte, int64, error) {
	logFile := ""
	if h.Deps.Core != nil {
		logFile = h.Deps.Core.LogFile()
	}
	if logFile == "" {
		return nil, 0, ErrNoLogFile
	}
	return fsx.ReadFileTail(logFile, limit, end)
}

// botInfo is the process load and trading-entry state of the robot.
type botInfo struct {
	CPUPct       float64 `json:"cpuPct"`
	RAMPct       float64 `json:"ramPct"`
	LastProcess  int64   `json:"lastProcess"`
	Env          string  `json:"env"`
	AllowTradeAt int64   `json:"allowTradeAt"`
}

func (h *Portfolio) readBotInfo(ctx context.Context, account string) (*botInfo, error) {
	percent, err := cpu.PercentWithContext(ctx, time.Second, false)
	if err != nil {
		return nil, err
	}
	v, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return nil, err
	}
	return &botInfo{CPUPct: percent[0], RAMPct: v.UsedPercent, LastProcess: h.LastProcessMS(), Env: h.RunEnv(),
		AllowTradeAt: h.NoEnterUntil(account)}, nil
}
