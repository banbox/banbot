package biz

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// AccountKind is how one account's orders are executed and its equity is valued.
type AccountKind uint8

const (
	// AccountSim: a simulated ledger (SimBroker + wallet): backtest, optimisation, dry-run.
	AccountSim AccountKind = iota
	// AccountShared: a borrowed SharedAccount (SharedOrderMgr); equity is read from its ledger.
	AccountShared
	// AccountHub: a Hub account (HubOrderMgr, or a read-only HubAccountReader); equity is read from the Hub.
	AccountHub
)

func (k AccountKind) String() string {
	switch k {
	case AccountShared:
		return "shared"
	case AccountHub:
		return "hub"
	}
	return "sim"
}

// Optional account capabilities. A manager implements the ones it has; Account resolves them once when it is
// built, so the per-bar loops and the remote commands call the hook instead of asserting a concrete manager type.

// barObserver is implemented by managers that follow the series clock themselves (SimBroker): they record which
// series were observed, resolve the sub-bar matching timeframe, sweep delisted symbols and keep an order cache.
type barObserver interface {
	recordSeriesObserved(sid int32, tf string, endMS int64)
	effectiveMatchTimeFrame(od *ormo.InOutOrder, evt *orm.DataSeries) string
	sweepDelisted(atMS int64) *errs.Error
	UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error
	cachedOpenOrders(orders map[int64]*ormo.InOutOrder) []*ormo.InOutOrder
}

// kindedMgr reports the AccountKind a manager serves.
type kindedMgr interface{ accountKind() AccountKind }

// orderObservable lets a backtest observer wrap the manager's enter/exit callbacks (restore undoes the wrap);
// isBacktest tells whether the manager is a local backtest manager.
type orderObservable interface {
	isBacktest() bool
	observeBacktestOrders(account string, observe strat.FnOdChange) (restore func())
}

// positionCloser closes every position at a historical boundary (the end of a backtest segment).
type positionCloser interface{ cleanUpAt(atMS int64) *errs.Error }

// orderStamper reports a value that changes whenever the manager sends a command or applies a polled change;
// ok=false means a command is in flight.
type orderStamper interface{ orderStamp() (v [2]int64, ok bool) }

// approvalEvidencer reads the Hub journal for a remote approval.
type approvalEvidencer interface {
	mcpApprovalEvidence(strategy, commandID string, orderID int64) (RemoteApprovalEvidence, bool)
}

// accountValuation reads the equity of an account whose ledger is not the local wallet.
type accountValuation interface{ Metrics() strat.AccountMetrics }

// Account is one registered account of a runtime: the manager serving its orders, the wallet showing its
// balances, how its equity is valued and the optional hooks of its manager. It is resolved from the runtime's
// AccountBook, the order-manager registry and the wallet registry whenever one of them changes (see
// accountRunSet) and is immutable afterwards.
type Account struct {
	// Name is the account that owns the manager, wallet and open orders serving this account (a simulated
	// runtime serves every execution account through its default account).
	Name   string
	Kind   AccountKind
	Orders IOrderMgr
	Wallet *VenueBalances

	deps *RuntimeDeps
	// val reads the equity from a shared/Hub ledger; nil for a wallet-valued account.
	val  accountValuation
	bars barObserver
}

func newAccount(d *RuntimeDeps, name string, mgr IOrderMgr, wallet *VenueBalances) *Account {
	a := &Account{Name: name, Orders: mgr, Wallet: wallet, deps: d, val: d.valuation()}
	a.bars, _ = mgr.(barObserver)
	switch k, ok := mgr.(kindedMgr); {
	case ok:
		a.Kind = k.accountKind()
	case d.ExecKind() == ExecHub, a.val != nil && d.ExecKind() == ExecLocal:
		a.Kind = AccountHub
	case d.ExecKind() == ExecShared:
		a.Kind = AccountShared
	}
	return a
}

// Metrics is the one valuation of the account: the shared or Hub ledger when it has one, else its wallet.
func (a *Account) Metrics() strat.AccountMetrics {
	if a.val != nil {
		return a.val.Metrics()
	}
	return a.walletMetrics()
}

// IsHub reports that the account is served by a Hub.
func (a *Account) IsHub() bool { return a != nil && a.Kind == AccountHub }

func (m *HubOrderMgr) accountKind() AccountKind    { return AccountHub }
func (m *SharedOrderMgr) accountKind() AccountKind { return AccountShared }
func (o *SimBroker) accountKind() AccountKind      { return AccountSim }

var (
	_ barObserver       = (*SimBroker)(nil)
	_ orderObservable   = (*SimBroker)(nil)
	_ positionCloser    = (*SimBroker)(nil)
	_ orderStamper      = (*HubOrderMgr)(nil)
	_ approvalEvidencer = (*HubOrderMgr)(nil)
)
