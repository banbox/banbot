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
	"github.com/banbox/banbot/pkg/fsx"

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

// BotOrder is one position of the bot_orders payload. EnterIntent and ExitIntent are the engine's own role
// statements of its legs (ormo.LegIntent); ExitIntent is present once the order has an exit leg. The site reads
// them instead of inferring closes from entry links.
type BotOrder struct {
	*ormo.InOutOrder
	CurPrice float64 `json:"curPrice"`
	// CurPriceMS is the time of the price behind CurPrice, 0 when CurPrice is not from the price feed
	// (a closed order shows its exit price).
	CurPriceMS  int64           `json:"cur_price_ms,omitempty"`
	EnterIntent ormo.LegIntent  `json:"enter_intent"`
	ExitIntent  *ormo.LegIntent `json:"exit_intent,omitempty"`
	// OrderRef is the identity of the position that survives the close: the ledger lot of the open projection,
	// which the archived row keeps while its database ID differs. Empty for orders without a lot.
	OrderRef string `json:"order_ref,omitempty"`
	// HistoryShared is set on a closed row of a shared dry-run history that names no account.
	HistoryShared bool `json:"history_shared_across_accounts,omitempty"`
}

// NewBotOrder wraps od with its mark price and leg intents.
func NewBotOrder(od *ormo.InOutOrder, curPrice float64) *BotOrder {
	b := &BotOrder{InOutOrder: od, CurPrice: curPrice, EnterIntent: ormo.EnterIntentOf(od)}
	if od.Exit != nil {
		exit := ormo.ExitIntentOf(od)
		b.ExitIntent = &exit
	}
	return b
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

// botOrderFilter is the pure reading of a BotOrderArgs request.
type botOrderFilter struct {
	symbols              []string
	status               int // 0 any, 1 open, 2 history
	dirt                 int
	minStatus, maxStatus int64
}

func newBotOrderFilter(data BotOrderArgs, scoped bool) botOrderFilter {
	f := botOrderFilter{minStatus: int64(ormo.InOutStatusInit), maxStatus: int64(ormo.InOutStatusDelete)}
	if data.Symbols != "" {
		f.symbols = strings.Split(data.Symbols, ",")
	}
	if data.Status == "open" || data.Status == "wait" || scoped && data.Status == "active" {
		f.status = 1
	} else if data.Status == "his" {
		f.status = 2
	}
	if data.Dirt == "long" {
		f.dirt = core.OdDirtLong
	} else if data.Dirt == "short" {
		f.dirt = core.OdDirtShort
	}
	if data.Status == "open" {
		f.minStatus = ormo.InOutStatusPartEnter
		f.maxStatus = ormo.InOutStatusPartExit
	} else if data.Status == "wait" {
		f.minStatus = ormo.InOutStatusInit
		f.maxStatus = ormo.InOutStatusInit
	}
	return f
}

// matchesOpen reports whether an in-memory open order passes the request filters.
func (f botOrderFilter) matchesOpen(od *ormo.InOutOrder, data BotOrderArgs) bool {
	return od != nil && od.Status < ormo.InOutStatusFullExit &&
		(data.Strategy == "" || od.Strategy == data.Strategy) &&
		(data.TimeFrame == "" || od.Timeframe == data.TimeFrame) &&
		(data.EnterTag == "" || od.EnterTag == data.EnterTag) &&
		(len(f.symbols) == 0 || slices.Contains(f.symbols, od.Symbol)) &&
		!(f.dirt == core.OdDirtLong && od.Short || f.dirt == core.OdDirtShort && !od.Short)
}

func (h *Portfolio) ReadBotOrders(ctx context.Context, acc string, data BotOrderArgs, scoped bool) ([]*BotOrder, error) {
	taskID := h.TaskID(acc)
	f := newBotOrderFilter(data, scoped)
	query := ormo.GetOrdersArgs{
		TaskID:      taskID,
		Strategy:    data.Strategy,
		Pairs:       f.symbols,
		TimeFrame:   data.TimeFrame,
		Status:      f.status,
		Dirt:        f.dirt,
		CloseAfter:  data.StartMs,
		CloseBefore: data.StopMs,
		Limit:       data.Limit,
		AfterID:     data.AfterID,
		EnterTag:    data.EnterTag,
		ExitTag:     data.ExitTag,
		Account:     h.HistoryAccount(acc),
	}
	// A nonpositive task ID does not identify this account's history.
	var orders []*ormo.InOutOrder
	if !scoped || taskID > 0 {
		sess, conn, openErr := h.OrderReadConn(ctx)
		if openErr != nil {
			return nil, openErr
		}
		var err *errs.Error
		orders, err = sess.GetOrders(ctx, query)
		conn.Close() // the rows are read: projections, locks and pricing below need no handle
		if err != nil {
			return nil, err
		}
	}
	// An execution-backed runtime stores closed orders only; its open orders
	// are projections of the account ledger held in memory.
	if (h.OrderReadExecutionBacked(acc) || scoped && taskID <= 0) && f.status != 2 {
		projected, err := h.projectedOpenOrders(ctx, acc, f, data)
		if err != nil {
			return nil, err
		}
		orders = append(orders, projected...)
	}
	odList := make([]*BotOrder, 0, len(orders))
	for _, od := range orders {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if od.Status < f.minStatus || od.Status > f.maxStatus {
			continue
		}
		price, err := h.markBotOrder(od, scoped)
		if err != nil {
			return nil, err
		}
		// projections of an execution account carry no quote_cost: show the filled notional like stored orders do
		if od.QuoteCost == 0 && od.Enter != nil && od.Enter.Average > 0 && od.Enter.Filled > 0 {
			od.QuoteCost = od.Notional(od.Enter.Average, od.Enter.Filled)
		}
		od.NanInfTo(0)
		ref, shared := od.GetInfoString("shared_lot"), h.Unattributed(od)
		if h.GatewayRead {
			// Order info is an open-ended strategy metadata map.
			od.Info = nil
		}
		row := NewBotOrder(od, price)
		row.CurPriceMS = h.feedPriceMS(od, price)
		row.OrderRef, row.HistoryShared = ref, shared
		odList = append(odList, row)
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

// projectedOpenOrders lists the matching in-memory open orders from copies, because pricing updates
// the order it is given.
func (h *Portfolio) projectedOpenOrders(ctx context.Context, acc string, f botOrderFilter, data BotOrderArgs) ([]*ormo.InOutOrder, error) {
	open, lock := h.OpenOrders(acc)
	if open == nil {
		return nil, nil
	}
	lock.Lock()
	defer lock.Unlock()
	var result []*ormo.InOutOrder
	for _, od := range open {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f.matchesOpen(od, data) {
			result = append(result, od.Clone())
		}
	}
	return result, nil
}

// markBotOrder returns the price an order is shown at and re-marks open orders at the current price.
// feedPriceMS is the time of the feed price an open order is shown with, 0 when it shows no feed price.
func (h *Portfolio) feedPriceMS(od *ormo.InOutOrder, price float64) int64 {
	if price <= 0 || od.Status >= ormo.InOutStatusFullExit || od.ExitTag != "" ||
		h.Deps.Market == nil || h.Deps.Market.Prices == nil {
		return 0
	}
	_, atMS := h.Deps.Market.Prices.LastKnownAt(int32(od.Sid))
	return atMS
}

func (h *Portfolio) markBotOrder(od *ormo.InOutOrder, scoped bool) (float64, error) {
	if od.Status >= ormo.InOutStatusFullExit && od.Exit != nil && od.Exit.Average > 0 {
		// A closed order is final: its stored profit must not be re-marked
		// at the current price (a market exit has no limit price to fall
		// back on, so the branch below used to do exactly that).
		return od.Exit.Average, nil
	}
	if od.ExitTag != "" && od.Exit != nil && od.Exit.Price > 0 {
		return od.Exit.Price, nil
	}
	price := h.PriceSid(int32(od.Sid))
	if price > 0 {
		od.UpdateProfits(price)
		if !scoped {
			if err := od.UpdateTrailing(price); err != nil {
				return price, err
			}
		}
	}
	return price, nil
}

func executionBalanceData(currency string, metrics strat.AccountMetrics) (*BalancePayload, error) {
	if !metrics.Valid {
		return nil, errs.NewMsg(core.ErrRunTime, "execution account balance is unavailable")
	}
	return &BalancePayload{
		Stale:         metrics.Stale,
		PriceAtMS:     metrics.PriceAtMS,
		SchemaVersion: common.SchemaBalance,
		Items: []BalanceItem{{
			Symbol:    currency,
			Total:     metrics.Equity,
			Free:      metrics.Available,
			Used:      metrics.Equity - metrics.Available,
			TotalFiat: metrics.Equity,
		}},
		Total: metrics.Equity,
	}, nil
}

func (h *Portfolio) ReadBalance(ctx context.Context, account string) (*BalancePayload, error) {
	if h.GatewayRead {
		ledger := h.ReadDashboardLedger(ctx, true)
		if ledger.Mode != "" {
			data, err := executionBalanceData(ledger.Currency, h.GatewayExecutionMetrics(ledger.Snapshot))
			if err == nil && ledger.Snapshot != nil {
				data.Items = executionCashItems(data, exacct.SnapshotAccountView(*ledger.Snapshot, nil), h.GatewayExecutionMetrics(ledger.Snapshot))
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
			data.Items = executionCashItems(data, snapshot.AccountView, metrics)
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
func executionCashItems(data *BalancePayload, view ledger.AccountView, metrics strat.AccountMetrics) []BalanceItem {
	if metrics.Valid {
		impliedBaseMargin(&view, metrics.Available)
	}
	if items := balanceItems(view); len(items) > 0 {
		return items
	}
	return data.Items
}

func (h *Portfolio) WalletBalance(wallet *acct.VenueBalances) *BalancePayload {
	if view := wallet.AccountView(); view != nil {
		// a simulated account: per-currency cash straight from its ledger
		total := wallet.FiatValue(true)
		if view.Equity != nil {
			total = *view.Equity
		}
		return &BalancePayload{SchemaVersion: common.SchemaBalance, Items: balanceItems(*view), Total: total}
	}
	return &BalancePayload{SchemaVersion: common.SchemaBalance, Items: h.walletItems(wallet), Total: wallet.FiatValue(true)}
}

func (h *Portfolio) ReadConfig() ([]byte, error) {
	// 因在线更新配置有很多限制，大多数配置无法即刻生效，故暂不提供在线修改
	cfg := h.ConfigView()
	if cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime configuration is required")
	}
	return cfg.PublicYAML()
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
	SchemaVersion int             `json:"schema_version"`
	Jobs          []*stratJobItem `json:"jobs"`
	Strats        map[string]int  `json:"strats"`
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
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			counts[orderKey{od.Symbol, od.Timeframe, od.Strategy}]++
		}
	}
	lock.Unlock()
	for pairTF, jobMap := range jobs {
		arr := strings.SplitN(pairTF, "_", 3)
		var price float64
		if len(arr) >= 2 {
			price = max(h.Price(arr[0]), 0) // -1 is "no fresh price"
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
	return &stratJobs{SchemaVersion: common.SchemaStratJobs, Jobs: items, Strats: versions}, nil
}

// performance is the closed-order profit grouped by the requested key, with the entry and exit tag groups.
type performance struct {
	SchemaVersion int          `json:"schema_version"`
	Items         []*GroupItem `json:"items"`
	Enters        []*GroupItem `json:"enters"`
	Exits         []*GroupItem `json:"exits"`
	// Total aggregates every closed order of the request (not only the returned groups); Key is empty and an
	// empty window gives zero counts.
	Total *GroupItem `json:"total"`
	// Durations is the mean holding time (seconds) of the winning, draw and losing closed orders of the request.
	Durations     *HoldDurations `json:"durations"`
	HistoryShared bool           `json:"history_shared_across_accounts,omitempty"`
}

func (h *Portfolio) readPerformance(ctx context.Context, acc string, data performanceArgs, location *time.Location, requireTask bool) (*performance, error) {
	taskID := h.TaskID(acc)
	if requireTask && taskID <= 0 {
		return &performance{SchemaVersion: common.SchemaPerformance, Items: []*GroupItem{}, Enters: []*GroupItem{}, Exits: []*GroupItem{}, Total: &GroupItem{}, Durations: &HoldDurations{}}, nil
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
		Account:     h.HistoryAccount(acc),
	}
	if h.GatewayRead {
		query.MaxRows = gateway.MaxPerformanceRows
	}
	orders, err := sess.GetOrders(ctx, query)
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
	return &performance{SchemaVersion: common.SchemaPerformance, Items: res, Enters: enterTags, Exits: exitTags, Total: groupTotal(orders), Durations: holdDurations(orders), HistoryShared: h.Unattributed(orders...)}, nil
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
	SchemaVersion int     `json:"schema_version"`
	CPUPct        float64 `json:"cpuPct"`
	RAMPct        float64 `json:"ramPct"`
	LastProcess   int64   `json:"lastProcess"`
	Env           string  `json:"env"`
	AllowTradeAt  int64   `json:"allowTradeAt"`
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
	// an execution-backed robot keeps its feed progress away from Market.PairCopied: the account's dashboard
	// feed tracker knows when its last row arrived
	lastProcess := h.LastProcessMS()
	if market := common.MarketFrom(ctx); market != nil {
		lastProcess = max(lastProcess, market.LastMS.Load())
	}
	return &botInfo{SchemaVersion: common.SchemaBotInfo, CPUPct: percent[0], RAMPct: v.UsedPercent, LastProcess: lastProcess, Env: h.RunEnv(),
		AllowTradeAt: h.NoEnterUntil(account)}, nil
}
