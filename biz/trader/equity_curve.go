package trader

import (
	"context"
	"math"
	"sort"
	"sync"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

// EquityIntervalMS is the recording period of the live equity curve.
const EquityIntervalMS = int64(5 * 60 * 1000)

const equityPruneEveryMS = int64(3600 * 1000)

// EquityInputs is one reading of the two equity series of an account.
type EquityInputs struct {
	Account  string
	TaskID   int64
	Currency string
	// BotPnL is the net profit of this bot's orders: finished orders plus the
	// unrealized Profit of open ones.
	BotPnL     float64
	OpenOrders int
	// OpenAttr is the open part of BotPnL per strategy and per market (nil when TaskID <= 0).
	OpenAttr *ormo.OpenAttr
	// Equity is the account equity (exchange wallet or execution ledger),
	// valid only when EquityValid is true.
	Equity      float64
	EquityValid bool
	// Real reports an exchange-backed environment; dry_run and backtests have
	// no exchange equity, only a simulated one used to anchor the bot curve.
	Real bool
}

// ExchangeEquity returns the exchange account equity when the environment is
// real and the value is known.
func (in EquityInputs) ExchangeEquity() (float64, bool) {
	return in.Equity, in.Real && in.EquityValid
}

func validEquity(m strat.AccountMetrics) bool {
	return m.Valid && !m.Stale && m.Equity > 0 && !math.IsNaN(m.Equity) && !math.IsInf(m.Equity, 0)
}

// sumOpenProfit sums the Profit of the open orders and splits it per strategy and per market in the same pass.
// Orders are summed in ID order, so the totals do not depend on map iteration. market names the market of a symbol
// ("" or nil: the unknown dimension).
func sumOpenProfit(open map[int64]*ormo.InOutOrder, lock *deadlock.Mutex, market func(symbol string) string) (float64, int, *ormo.OpenAttr) {
	attr := &ormo.OpenAttr{}
	if lock == nil {
		return 0, 0, attr
	}
	lock.Lock()
	defer lock.Unlock()
	ods := make([]*ormo.InOutOrder, 0, len(open))
	for _, od := range open {
		if od != nil && od.Status < ormo.InOutStatusFullExit {
			ods = append(ods, od)
		}
	}
	sort.Slice(ods, func(i, j int) bool { return ods[i].ID < ods[j].ID })
	var pnl float64
	for _, od := range ods {
		pnl += od.Profit
		if math.IsNaN(od.Profit) || math.IsInf(od.Profit, 0) {
			continue
		}
		if attr.Strategies == nil {
			attr.Strategies, attr.Markets = map[string]float64{}, map[string]float64{}
		}
		s, m := od.Strategy, ""
		if market != nil {
			m = market(od.Symbol)
		}
		if s == "" {
			s = metrics.UnknownDim
		}
		if m == "" {
			m = metrics.UnknownDim
		}
		attr.Strategies[s] += od.Profit
		attr.Markets[m] += od.Profit
	}
	return pnl, len(ods), attr
}

// CollectEquityInputs reads the bot pnl and the account equity of one account
// of a runtime. refresh allows a stale exchange wallet to be re-synced; a sync
// failure is logged and leaves the (possibly stale) wallet value in place.
func CollectEquityInputs(ctx context.Context, deps *biz.RuntimeDeps, account string, refresh bool) (EquityInputs, *errs.Error) {
	in := EquityInputs{Account: account, TaskID: -1}
	if deps.Orders == nil {
		return in, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	in.TaskID = deps.Orders.GetTaskID(account)
	in.Real = deps.Core != nil && deps.Core.IsReal()
	if in.TaskID <= 0 {
		return in, nil
	}
	_, conn, err := deps.Orders.ReadConn(ctx)
	if err != nil {
		return in, err
	}
	if !in.Real {
		// another process of the bot may have recorded that the task is shared since this one started
		if task, taskErr := ormo.New(conn).GetTask(ctx, in.TaskID); taskErr == nil && task.Info != deps.Orders.GetTask(account).Info {
			deps.Orders.SetTask(account, task)
		}
	}
	of := ""
	if deps.Orders.GetTask(account).Owner().SharedSince > 0 {
		of = account
	}
	closed, err := ormo.ClosedProfitSumOf(ctx, conn, in.TaskID, of)
	conn.Close()
	if err != nil {
		return in, err
	}
	openOds, lock := deps.Orders.GetOpenODs(account)
	openPnl, openNum, openAttr := sumOpenProfit(openOds, lock, func(symbol string) string {
		if m := deps.MarketForSymbol(symbol); m != nil {
			return m.Label
		}
		return ""
	})
	in.BotPnL, in.OpenOrders, in.OpenAttr = closed+openPnl, openNum, openAttr

	currency, metrics, backed, _ := ExecutionAccountBalance(deps, account)
	if !backed {
		if refresh && in.Real && deps.Trading != nil && deps.Markets.Len() > 0 {
			if wallet := deps.Trading.LookupWallet(account); wallet != nil {
				// nil = the trading venue of the wallet's account
				if e := wallet.RefreshIfStaleWith(nil, accountpkg.WalletStaleMS); e != nil {
					log.Warn("equity curve: refresh stale wallet fail", zap.String("acc", account), zap.Error(e))
				}
			}
		}
		metrics = readRuntimeAccountMetrics(deps, account)
		if cfg := deps.ConfigView(); cfg != nil && cfg.BaseCurrency != "" {
			currency = cfg.BaseCurrency
		}
	}
	in.Currency = currency
	in.Equity, in.EquityValid = metrics.Equity, validEquity(metrics)
	return in, nil
}

// EquityRecorder writes the live equity snapshots of every account of a
// runtime. Failures are logged, never returned to the trading path.
type EquityRecorder struct {
	deps      *biz.RuntimeDeps
	clock     func() int64
	collect   func(ctx context.Context, account string, refresh bool) (EquityInputs, *errs.Error)
	mu        sync.Mutex
	lastPrune map[int64]int64
}

// NewEquityRecorder builds a recorder; clock defaults to the runtime clock, which must then be bound: a
// snapshot is stamped with business time, never a wall-clock fallback.
func NewEquityRecorder(deps *biz.RuntimeDeps, clock func() int64) *EquityRecorder {
	if clock == nil {
		if deps.Clock == nil {
			panic("trader: NewEquityRecorder needs a clock or a runtime with a bound clock")
		}
		clock = deps.Clock.TimeMS
	}
	r := &EquityRecorder{deps: deps, clock: clock, lastPrune: map[int64]int64{}}
	r.collect = func(ctx context.Context, account string, refresh bool) (EquityInputs, *errs.Error) {
		return CollectEquityInputs(ctx, r.deps, account, refresh)
	}
	return r
}

func (r *EquityRecorder) accounts() []string {
	set := map[string]bool{}
	for name := range r.deps.Accounts.Map() {
		set[name] = true
	}
	if len(set) == 0 {
		if cfg := r.deps.ConfigView(); cfg != nil {
			for name := range cfg.Accounts {
				set[name] = true
			}
		}
	}
	if len(set) == 0 && r.deps.DefaultAccount != "" {
		set[r.deps.DefaultAccount] = true
	}
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// RecordAll writes one snapshot per account. refresh lets stale exchange
// wallets re-sync first (skipped at shutdown to stay fast).
func (r *EquityRecorder) RecordAll(refresh bool) {
	if r == nil || r.deps.Orders == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clock()
	for _, acc := range r.accounts() {
		if err := r.recordAccount(acc, now, refresh); err != nil {
			log.Warn("record equity snapshot fail", zap.String("acc", acc), zap.Error(err))
		}
	}
}

func (r *EquityRecorder) recordAccount(account string, now int64, refresh bool) *errs.Error {
	// The runtime's values, but not its cancellation: the final snapshot is written while the runtime stops.
	ctx := context.WithoutCancel(r.deps.Context())
	in, err := r.collect(ctx, account, refresh)
	if err != nil || in.TaskID <= 0 {
		return err
	}
	_, conn, err := r.deps.Orders.Conn(ctx, true)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err = ormo.EnsureEquitySnapshotTable(ctx, conn); err != nil {
		return err
	}
	base, _, ok, err := ormo.LoadEquityBaseSince(ctx, conn, in.TaskID, r.deps.Orders.GetTask(account).Owner().SharedSince)
	if err != nil {
		return err
	}
	if !ok {
		if !in.EquityValid {
			// No anchor yet: wait for the first readable account equity.
			return nil
		}
		base = in.Equity - in.BotPnL
	}
	snap := &ormo.EquitySnapshot{
		TaskID: in.TaskID, TsMS: now, BotPnL: in.BotPnL, BotEquity: base + in.BotPnL,
		Currency: in.Currency, OpenOrders: in.OpenOrders, OpenAttr: in.OpenAttr,
	}
	if eq, ok := in.ExchangeEquity(); ok {
		snap.AccountEquity = &eq
	}
	if err = ormo.InsertEquitySnapshot(ctx, conn, snap); err != nil {
		return err
	}
	if now-r.lastPrune[in.TaskID] >= equityPruneEveryMS {
		r.lastPrune[in.TaskID] = now
		if _, err = ormo.PruneEquitySnapshots(ctx, conn, in.TaskID, now); err != nil {
			return err
		}
	}
	return nil
}
