package biz

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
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
	return m.Valid && m.Equity > 0 && !math.IsNaN(m.Equity) && !math.IsInf(m.Equity, 0)
}

func sumOpenProfit(open map[int64]*ormo.InOutOrder, lock *deadlock.Mutex) (float64, int) {
	if lock == nil {
		return 0, 0
	}
	lock.Lock()
	defer lock.Unlock()
	var pnl float64
	num := 0
	for _, od := range open {
		if od == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		pnl += od.Profit
		num++
	}
	return pnl, num
}

// CollectEquityInputs reads the bot pnl and the account equity of one account
// of a runtime. refresh allows a stale exchange wallet to be re-synced; a sync
// failure is logged and leaves the (possibly stale) wallet value in place.
func CollectEquityInputs(ctx context.Context, deps RuntimeDeps, account string, refresh bool) (EquityInputs, *errs.Error) {
	in := EquityInputs{Account: account, TaskID: -1}
	if deps.Orders == nil {
		return in, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
	}
	in.TaskID = deps.Orders.GetTaskID(account)
	in.Real = deps.Core != nil && deps.Core.EnvReal
	if in.TaskID <= 0 {
		return in, nil
	}
	_, conn, err := deps.Orders.ReadConn(ctx)
	if err != nil {
		return in, err
	}
	closed, err := ormo.ClosedProfitSum(ctx, conn, in.TaskID)
	conn.Close()
	if err != nil {
		return in, err
	}
	openOds, lock := deps.Orders.GetOpenODs(account)
	openPnl, openNum := sumOpenProfit(openOds, lock)
	in.BotPnL, in.OpenOrders = closed+openPnl, openNum

	currency, metrics, backed, _ := ExecutionAccountBalance(deps, account)
	if !backed {
		if refresh && in.Real && deps.Trading != nil && deps.Exchange != nil {
			if wallet := deps.Trading.LookupWallet(account); wallet != nil {
				if e := wallet.RefreshIfStaleWith(deps.Exchange, WalletStaleMS); e != nil {
					log.Warn("equity curve: refresh stale wallet fail", zap.String("acc", account), zap.Error(e))
				}
			}
		}
		metrics = readRuntimeAccountMetrics(deps, account)
		if cfg := deps.ConfigView(); cfg != nil && len(cfg.StakeCurrency) > 0 {
			currency = cfg.StakeCurrency[0]
		}
	}
	in.Currency = currency
	in.Equity, in.EquityValid = metrics.Equity, validEquity(metrics)
	return in, nil
}

// CollectLegacyEquityInputs is CollectEquityInputs for the process-global
// (non-runtime) stack.
func CollectLegacyEquityInputs(ctx context.Context, account string) (EquityInputs, *errs.Error) {
	in := EquityInputs{Account: account, TaskID: ormo.GetTaskID(account), Real: core.EnvReal}
	if in.TaskID <= 0 {
		return in, nil
	}
	_, conn, err := (*ormo.OrderState)(nil).ReadConn(ctx)
	if err != nil {
		return in, err
	}
	closed, err := ormo.ClosedProfitSum(ctx, conn, in.TaskID)
	conn.Close()
	if err != nil {
		return in, err
	}
	openOds, lock := ormo.GetOpenODs(account)
	openPnl, openNum := sumOpenProfit(openOds, lock)
	in.BotPnL, in.OpenOrders = closed+openPnl, openNum
	metrics := readLegacyAccountMetrics(account)
	if len(config.StakeCurrency) > 0 {
		in.Currency = config.StakeCurrency[0]
	}
	in.Equity, in.EquityValid = metrics.Equity, validEquity(metrics)
	return in, nil
}

// EquityRecorder writes the live equity snapshots of every account of a
// runtime. Failures are logged, never returned to the trading path.
type EquityRecorder struct {
	deps      RuntimeDeps
	clock     func() int64
	collect   func(ctx context.Context, account string, refresh bool) (EquityInputs, *errs.Error)
	mu        sync.Mutex
	lastPrune map[int64]int64
}

// NewEquityRecorder builds a recorder; clock defaults to the runtime clock.
func NewEquityRecorder(deps RuntimeDeps, clock func() int64) *EquityRecorder {
	if clock == nil {
		if deps.Clock != nil {
			clock = deps.Clock.TimeMS
		} else {
			clock = func() int64 { return time.Now().UnixMilli() }
		}
	}
	r := &EquityRecorder{deps: deps, clock: clock, lastPrune: map[int64]int64{}}
	r.collect = func(ctx context.Context, account string, refresh bool) (EquityInputs, *errs.Error) {
		return CollectEquityInputs(ctx, r.deps, account, refresh)
	}
	return r
}

func (r *EquityRecorder) accounts() []string {
	set := map[string]bool{}
	for name := range r.deps.Accounts {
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
	ctx := context.Background()
	in, err := r.collect(ctx, account, refresh)
	if err != nil || in.TaskID <= 0 {
		return err
	}
	_, conn, err := r.deps.Orders.Conn(true)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err = ormo.EnsureEquitySnapshotTable(ctx, conn); err != nil {
		return err
	}
	base, _, ok, err := ormo.LoadEquityBase(ctx, conn, in.TaskID)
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
		Currency: in.Currency, OpenOrders: in.OpenOrders,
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
