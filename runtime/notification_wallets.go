package runtime

import (
	"context"
	"math"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/notify"
)

// ledgerWallets answers the bot's wallet command for an execution account from the same ledger the dashboard
// reads, and from the runtime wallets otherwise. A figure that cannot be valued is NaN.
type ledgerWallets struct {
	deps    *biz.RuntimeDeps
	wallets notify.WalletInfoProvider
}

func (l ledgerWallets) GetSummary(account string) (total, available, unrealized float64) {
	// the binding is read on every call: it can be attached after the session was built
	_, metrics, backed, _ := trader.ExecutionAccountBalance(l.deps, account)
	if !backed {
		return l.wallets.GetSummary(account)
	}
	if !metrics.Valid {
		return math.NaN(), math.NaN(), math.NaN()
	}
	ctx, cancel := context.WithTimeout(l.deps.Context(), 5*time.Second)
	defer cancel()
	profit, ok := l.deps.DashboardLedger(true).OpenProfit(ctx, l.deps)
	if !ok {
		profit = math.NaN()
	}
	return metrics.Equity, metrics.Available, profit
}
