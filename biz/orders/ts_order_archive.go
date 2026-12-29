package orders

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// EnsureTimeSeriesOrderTask creates or loads the trades-database task that
// owns archived orders of a live runtime. Without a task nothing is archived.
func EnsureTimeSeriesOrderTask(deps *biz.RuntimeDeps) {
	if deps.Core == nil || !deps.Core.IsLive() || deps.Orders == nil {
		return
	}
	if deps.Orders.GetTaskID(deps.DefaultAccount) >= 0 {
		return
	}
	name := ""
	if deps.Config != nil && deps.Config.View() != nil {
		name = deps.Config.View().Name
	}
	name = orderTaskName(name)
	if err := ormo.InitLiveTasksWithState(deps.Context(), deps.Orders, []string{deps.DefaultAccount}, name, deps.Core.IsReal()); err != nil {
		deps.Logger().Warn("order history disabled: trades database task unavailable", zap.String("account", deps.DefaultAccount), zap.Error(err))
	}
}

func orderTaskName(botName string) string {
	if botName == "" {
		return "banbot"
	}
	return botName
}

// PrepareTimeSeriesOrderTasks creates the history tasks of all accounts of a live run in one step, before their
// robots start: which account keeps a history that dry-run accounts shared depends on the whole set
// (ormo.InitLiveTasksWithState). botName is the configured name, which also names the database file.
func PrepareTimeSeriesOrderTasks(ctx context.Context, dataDir, botName string, accounts []string, real bool) *errs.Error {
	if dataDir == "" || len(accounts) == 0 {
		return nil
	}
	state := ormo.NewOrderState()
	defer func() { _ = state.SQLite().Close() }()
	state.BindTradesPath(filepath.Join(dataDir, fmt.Sprintf("orders_%s.db", botName)))
	return ormo.InitLiveTasksWithState(ctx, state, accounts, orderTaskName(botName), real)
}

func timeSeriesArchiveKey(account ledger.AccountKey, strategy ledger.StrategyID, lot ledger.VirtualLotID) string {
	return account.VenueSessionIdentity + "|" + account.Account + "|" + account.SettlementDomain + "|" + string(strategy) + "|" + string(lot)
}

// orderArchiver writes closed projections and backs off after a failure so a
// broken trades database is not retried on every projection poll. The backoff is measured on the runtime clock
// (wall time in live, simulated time in a replay).
type orderArchiver struct {
	retryAfterMS int64
}

const orderArchiveRetryMS = 30_000

// archive is offered closed projections only. It reports whether nothing
// remains to be done for od: it was written, already present, or is not
// history (never filled). It returns false when the
// order should be offered again later.
func (a *orderArchiver) archive(deps *biz.RuntimeDeps, od *ormo.InOutOrder, key string) bool {
	if od == nil || od.IOrder == nil || od.Enter == nil {
		return true
	}
	if od.Enter.Filled == 0 {
		return true
	}
	if od.Status != ormo.InOutStatusFullExit || od.Exit == nil || deps.Orders == nil {
		return false
	}
	// Projections record the close on the exit leg; history is keyed by ExitAt.
	exitAt := od.ExitAt
	if exitAt <= 0 {
		exitAt = od.Exit.UpdateAt
	}
	if exitAt <= 0 {
		return false
	}
	taskID := deps.Orders.GetTaskID(deps.DefaultAccount)
	if taskID < 0 || deps.Clock.TimeMS() < a.retryAfterMS {
		return false
	}
	view := od.Clone()
	view.TaskID, view.ExitAt = taskID, exitAt
	// The projection carries realized profit but not its rate.
	notional := view.Notional(view.Enter.Average, view.Enter.Filled)
	if notional > 0 && view.ProfitRate == 0 {
		view.ProfitRate = view.Profit / notional
	}
	if _, err := deps.Orders.ArchiveOrder(deps.Context(), view, key); err != nil {
		a.retryAfterMS = deps.Clock.TimeMS() + orderArchiveRetryMS
		deps.Logger().Warn("archive closed order failed; will retry", zap.String("key", key), zap.Error(err))
		return false
	}
	return true
}
