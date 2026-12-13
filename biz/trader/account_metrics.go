package trader

import (
	"sync"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func bindRuntimeAccountMetrics(deps *biz.RuntimeDeps) *errs.Error {
	if deps.Trading == nil || deps.DefaultAccount == "" {
		return nil
	}
	return deps.Strategies.BindAccountMetrics(deps.Trading, deps.DefaultAccount, func(account string) strat.AccountMetrics {
		return readRuntimeAccountMetrics(deps, account)
	})
}

// readRuntimeAccountMetrics values the account that serves the execution account `account`.
func readRuntimeAccountMetrics(deps *biz.RuntimeDeps, account string) strat.AccountMetrics {
	return runtimeAccountFor(deps, account).Metrics()
}

// accountFor returns the Account serving the execution account `account` (a simulated runtime serves every
// account through its default account). It comes from the current account snapshot; an account the snapshot does
// not cover (a name outside the AccountBook) is resolved on the spot.
func runtimeAccountFor(d *biz.RuntimeDeps, account string) *accountpkg.Account {
	acc := account
	if (d.Core == nil || !d.Core.IsReal()) && d.DefaultAccount != "" {
		acc = d.DefaultAccount
	} else if acc == "" {
		acc = d.DefaultAccount
	}
	if d.Trading != nil {
		if a := runtimeAccountRuns(d).account(acc); a != nil {
			return a
		}
	}
	return newAccount(d, acc, d.Trading.OrderManager(acc), d.Trading.LookupWallet(acc))
}

// valuation is the equity source of a shared or Hub account (nil: the wallet values the account). It is the one
// place that maps the execution composition to a ledger reader.
func runtimeValuation(d *biz.RuntimeDeps) accountpkg.AccountValuation {
	switch {
	case d.SharedExecution != nil:
		// a borrowed ledger, also the one behind an embedded Hub: read once here, never through the port as well
		return sharedValuation{d}
	case d.HubOrderBridge != nil:
		if reader := orders.HubTSAccountReader(d); reader != nil {
			return hubValuation{d, reader}
		}
		return emptyValuation{}
	}
	if reader := orders.LookupHubAccountReader(d); reader != nil {
		return hubValuation{d, reader}
	}
	return nil
}

type emptyValuation struct{}

func (emptyValuation) Metrics() strat.AccountMetrics { return strat.AccountMetrics{} }

type hubValuation struct {
	deps   *biz.RuntimeDeps
	reader *orders.HubAccountReader
}

func (v hubValuation) Metrics() strat.AccountMetrics { return v.reader.Read(v.deps) }

type sharedValuation struct{ deps *biz.RuntimeDeps }

func (v sharedValuation) Metrics() strat.AccountMetrics {
	return orders.ReadSharedAccountMetrics(v.deps)
}

// newAccount resolves the Account of a manager and wallet of this runtime.
func newAccount(d *biz.RuntimeDeps, name string, mgr accountpkg.IOrderMgr, wallet *accountpkg.VenueBalances) *accountpkg.Account {
	val := runtimeValuation(d)
	fallback := accountpkg.AccountSim
	switch kind := d.ExecKind(); {
	case kind == biz.ExecHub, val != nil && kind == biz.ExecLocal:
		fallback = accountpkg.AccountHub
	case kind == biz.ExecShared:
		fallback = accountpkg.AccountShared
	}
	var open accountpkg.OpenOrderSource
	if d.Trading != nil {
		open = d
	}
	return accountpkg.NewAccountOf(name, mgr, wallet, val, open, fallback)
}

// openSnapshotPool recycles the per-bar open-order snapshot buffers of observeAccountsEquity.
var openSnapshotPool = sync.Pool{New: func() any {
	buf := make([]*ormo.InOutOrder, 0, 64)
	return &buf
}}

func (t *Trader) observeAccountsEquity(runs *accountRunSet, odMatch bool, accOrders accountOrders) {
	if t == nil || t.runtime == nil {
		return
	}
	state := t.strategyState()
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() {
			continue
		}
		if run.acct.Val != nil {
			// a shared/Hub ledger values the account
			if state != nil {
				if m := run.acct.Metrics(); m.Valid && m.Equity > 0 {
					state.ObserveAccountEquity(run.name, m.Equity)
				}
			}
			continue
		}
		wallet := run.acct.Wallet
		if wallet == nil || len(wallet.Items) == 0 {
			continue
		}
		var open []*ormo.InOutOrder
		var snapBuf *[]*ormo.InOutOrder
		if odMatch {
			open = accOrders[i]
		} else {
			run.openLock.Lock()
			snapBuf = openSnapshotPool.Get().(*[]*ormo.InOutOrder)
			open = accountpkg.AppendOpenOrders((*snapBuf)[:0], run.openOds)
			run.openLock.Unlock()
		}
		ordersSynced := t.runtime.Core == nil || !t.runtime.Core.IsReal() ||
			(t.runtime.Orders != nil && t.runtime.Orders.GetSyncStamp(run.name) > 0)
		m := wallet.MetricsWith(open, ordersSynced, false) // only the equity is observed
		if snapBuf != nil {
			// AccountMetrics does not retain the slice.
			clear(open)
			*snapBuf = open[:0]
			openSnapshotPool.Put(snapBuf)
		}
		if m.Valid && m.Equity > 0 && state != nil {
			state.ObserveAccountEquity(run.name, m.Equity)
		}
	}
}

// ExecutionAccountBalance reports the balance of a runtime whose orders are
// owned by an execution account. backed is false for the wallet-based paths.
// remote is true when the account lives behind a Hub: such a robot holds no
// account credentials, so private exchange queries are not available to it.
// The balance is the ledger's settled cash plus marked positions (Equity) and
// what remains after margin (Available), in the account settlement currency.
func ExecutionAccountBalance(deps *biz.RuntimeDeps, account string) (currency string, metrics strat.AccountMetrics, backed, remote bool) {
	switch {
	case deps.SharedExecution != nil:
		currency = deps.SharedExecution.AccountKey().SettlementDomain
	case deps.HubOrderBridge != nil:
		currency, remote = deps.HubOrderBridge.Account.SettlementDomain, true
	case orders.LookupHubAccountReader(deps) != nil:
		// Factor-only Hub robot: read-only ledger binding, cached short-term.
		currency, remote = orders.LookupHubAccountReader(deps).Currency(), true
	default:
		return "", strat.AccountMetrics{}, false, false
	}
	return currency, readRuntimeAccountMetrics(deps, account), true, remote
}
