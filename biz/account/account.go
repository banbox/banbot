package account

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
	// AccountShared: a borrowed SharedAccount (TSOrderMgr on a ReplayHub in replay); equity is read from its ledger.
	AccountShared
	// AccountHub: a Hub account (TSOrderMgr, or a read-only HubAccountReader); equity is read from the Hub.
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

// barObserver is implemented by managers that follow the series clock themselves (SimBroker): they record which
// series were observed, resolve the sub-bar matching timeframe, sweep delisted symbols and keep an order cache.
type BarObserver interface {
	RecordSeriesObserved(sid int32, tf string, endMS int64)
	EffectiveMatchTimeFrame(od *ormo.InOutOrder, evt *orm.DataSeries) string
	SweepDelisted(atMS int64) *errs.Error
	UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error
	CachedOpenOrders(orders map[int64]*ormo.InOutOrder) []*ormo.InOutOrder
}

// kindedMgr reports the AccountKind a manager serves.
type KindedMgr interface{ AccountKind() AccountKind }

// orderObservable lets a backtest observer wrap the manager's enter/exit callbacks (restore undoes the wrap);
// isBacktest tells whether the manager is a local backtest manager.
type OrderObservable interface {
	IsBacktest() bool
	ObserveBacktestOrders(account string, observe strat.FnOdChange) (restore func())
}

// positionCloser closes every position at a historical boundary (the end of a backtest segment).
type PositionCloser interface{ CleanUpAt(atMS int64) *errs.Error }

// orderStamper reports a value that changes whenever the manager sends a command or applies a polled change;
// ok=false means a command is in flight.
type OrderStamper interface{ OrderStamp() (v [2]int64, ok bool) }

// approvedCloser is a manager that closes an approved order through its own frozen exit path (SimBroker).
type ApprovedCloser interface {
	// FreezeApprovedExit marks od as exiting with the approved amount, before the open-order lock is released.
	FreezeApprovedExit(od *ormo.InOutOrder, tag string, amount float64)
	// PostApprovedExit submits the frozen exit.
	PostApprovedExit(od *ormo.InOutOrder) (*ormo.InOutOrder, *errs.Error)
}

// identityExiter marks the managers (Hub, shared) that submit an exit against the order's identity: the approved
// close hands them a private copy of it.
type IdentityExiter interface{ SubmitsByIdentity() }

// approvalEvidencer reads the Hub journal for a remote approval.
type ApprovalEvidencer interface {
	McpApprovalEvidence(strategy, commandID string, orderID int64) (RemoteApprovalEvidence, bool)
}

// accountValuation reads the equity of an account whose ledger is not the local wallet.
type AccountValuation interface{ Metrics() strat.AccountMetrics }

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

	// open reads the open orders of the account for the wallet valuation; nil without a trading state.
	open OpenOrderSource
	// val reads the equity from a shared/Hub ledger; nil for a wallet-valued account.
	Val  AccountValuation
	Bars BarObserver
}

// openOrderSource reads the open orders of an account and whether they are in sync with the venue.
type OpenOrderSource interface {
	OpenOrdersOf(account string) (open []*ormo.InOutOrder, synced bool)
}

// newAccountOf builds the Account of a manager and wallet. fallback is the kind of an account whose manager does
// not report one (a runtime composition without a registered manager).
func NewAccountOf(name string, mgr IOrderMgr, wallet *VenueBalances, val AccountValuation, open OpenOrderSource, fallback AccountKind) *Account {
	a := &Account{Name: name, Orders: mgr, Wallet: wallet, open: open, Val: val, Kind: fallback}
	a.Bars, _ = mgr.(BarObserver)
	if k, ok := mgr.(KindedMgr); ok {
		a.Kind = k.AccountKind()
	}
	return a
}

// Metrics is the one valuation of the account: the shared or Hub ledger when it has one, else its wallet.
func (a *Account) Metrics() strat.AccountMetrics {
	if a.Val != nil {
		return a.Val.Metrics()
	}
	return a.walletMetrics()
}

// IsHub reports that the account is served by a Hub.
func (a *Account) IsHub() bool { return a != nil && a.Kind == AccountHub }
