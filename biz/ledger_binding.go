package biz

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// HubDashboardReader exposes ledger and mark reads of a Hub account. Newer ports can also implement the optional
// DashboardStatus, DashboardTargets and recovery reads.
type HubDashboardReader interface {
	Snapshot(context.Context, ledger.AccountKey) (ledger.AccountSnapshot, error)
	VisibleQuote(context.Context, ledger.AccountKey, string) (ledger.VisibleQuote, error)
}

// HubReaderBinding is the dashboard-facing view of the read-only Hub account reader a factor-only Hub runtime binds
// (orders.HubAccountReader publishes it on the runtime's TradingState when it is bound).
type HubReaderBinding struct {
	Currency string
	Account  ledger.AccountKey
	Client   HubDashboardReader
}

// BoundHubReader returns the factor-only Hub reader binding of the runtime, nil when none is bound.
func BoundHubReader(d *RuntimeDeps) *HubReaderBinding {
	if d.Trading == nil {
		return nil
	}
	return SlotOf[HubReaderBinding](d.Trading).Load()
}

// Ledger modes of a DashboardLedger.
const (
	LedgerEmbedded = "embedded" // the runtime borrows the process-owned shared account
	LedgerHub      = "hub"      // the account is served by a remote Hub (or a factor-only Hub reader)
)

// DashboardLedger is the execution ledger a dashboard reads for the runtime: the borrowed shared account, a Hub
// account, or nothing (Mode == ""). It is the one place that inspects the runtime's execution composition for
// the web layer, so handlers ask it for capabilities instead of looking at SharedExecution/HubOrderBridge.
type DashboardLedger struct {
	Mode, Currency string
	Account        ledger.AccountKey
	Hub            HubDashboardReader
	FactorOnly     bool
	Snapshot       *ledger.AccountSnapshot
	SnapshotError  error

	owner *account.SharedAccountBorrow
}

// DashboardLedger resolves the ledger binding. A factor-only Hub reader exposes its account and transport only
// when includeFactorOnly is set.
func (d *RuntimeDeps) DashboardLedger(includeFactorOnly bool) DashboardLedger {
	var ledger DashboardLedger
	switch {
	case d.SharedExecution != nil:
		ledger.Mode, ledger.Account, ledger.owner = LedgerEmbedded, d.SharedExecution.AccountKey(), d.SharedExecution
	case d.HubOrderBridge != nil:
		ledger.Mode, ledger.Account, ledger.Hub = LedgerHub, d.HubOrderBridge.Account, d.HubOrderBridge.Client
	default:
		reader := BoundHubReader(d)
		if reader == nil {
			return ledger
		}
		ledger.Mode, ledger.Currency, ledger.FactorOnly = LedgerHub, reader.Currency, true
		if !includeFactorOnly {
			return ledger
		}
		ledger.Account, ledger.Hub = reader.Account, reader.Client
	}
	return ledger
}

// HasOwner reports that the ledger is the embedded shared account of this process.
func (l DashboardLedger) HasOwner() bool { return l.owner != nil }

// Read fills the snapshot (or its error) from the embedded account or the Hub transport.
func (l DashboardLedger) Read(ctx context.Context) DashboardLedger {
	var snapshot ledger.AccountSnapshot
	var err error
	switch {
	case l.owner != nil:
		snapshot, err = l.owner.Snapshot(ctx)
	case l.Hub != nil:
		snapshot, err = l.Hub.Snapshot(ctx, l.Account)
	default:
		return l
	}
	l.Currency = l.Account.SettlementDomain
	l.SnapshotError = err
	if err == nil {
		l.Snapshot = &snapshot
	}
	return l
}

// AccountView is the embedded account's position view valued with marks; ok is false without an embedded account.
func (l DashboardLedger) AccountView(ctx context.Context, marks ledger.Marks) (view ledger.AccountView, ok bool, err error) {
	if l.owner == nil {
		return view, false, nil
	}
	view, err = l.owner.AccountView(ctx, marks)
	return view, true, err
}

// OrderHalt reads the order-rate halt of the bound account: the embedded one directly, a Hub one through the Hub
// RPC. ok is false when no account is bound or the Hub does not answer.
func (l DashboardLedger) OrderHalt(ctx context.Context) (halt store.OrderHalt, ok bool) {
	if l.owner != nil {
		return l.owner.Service().OrderHalt(), true
	}
	if hub, can := l.Hub.(interface {
		OrderHaltStatus(context.Context, ledger.AccountKey) (store.OrderHalt, error)
	}); can {
		if h, err := hub.OrderHaltStatus(ctx, l.Account); err == nil {
			return h, true
		}
	}
	return halt, false
}

// ResetOrderHalt clears the order-rate halt. bound is false when no execution account supports the reset.
func (l DashboardLedger) ResetOrderHalt(ctx context.Context, by string) (bound bool, err error) {
	if l.owner != nil {
		return true, l.owner.Service().ResetOrderHalt(ctx, by)
	}
	hub, ok := l.Hub.(interface {
		ResetOrderHalt(context.Context, ledger.AccountKey, string) error
	})
	if !ok {
		return false, nil
	}
	return true, hub.ResetOrderHalt(ctx, l.Account, by)
}

// Targets reads the latest factor target plan of the bound account; nil when unavailable.
func (l DashboardLedger) Targets(ctx context.Context) *hub.DashboardTargetPlan {
	if l.owner != nil {
		if view, err := l.owner.LatestPlan(ctx); err == nil {
			return &hub.DashboardTargetPlan{DecisionMS: view.DecisionMS, Targets: view.Targets, CarriedTargets: view.CarriedTargets}
		}
	}
	if hub, ok := l.Hub.(interface {
		DashboardTargets(context.Context, ledger.AccountKey) (*hub.DashboardTargetPlan, error)
	}); ok {
		if plan, err := hub.DashboardTargets(ctx, l.Account); err == nil {
			return plan
		}
	}
	return nil
}

// OwnerStatus is the dashboard status of the embedded account (checkpoint/day-start as in SharedAccountBorrow).
func (l DashboardLedger) OwnerStatus(ctx context.Context, checkpoint, dayStartMS int64) (account.DashboardAccountStatus, bool, error) {
	if l.owner == nil {
		return account.DashboardAccountStatus{}, false, nil
	}
	state, err := l.owner.DashboardStatus(ctx, checkpoint, dayStartMS)
	return state, true, err
}

// ExecutionBacked reports that the runtime's account money lives in an execution ledger (embedded or Hub).
func (d *RuntimeDeps) ExecutionBacked() bool {
	return d.SharedExecution != nil || d.HubOrderBridge != nil || BoundHubReader(d) != nil
}

// RemoteLedger reports that the account is served by a Hub this process does not own (credentials for the
// exchange live in the Hub, not here).
func (d *RuntimeDeps) RemoteLedger() bool {
	return d.SharedExecution == nil && (d.HubOrderBridge != nil || BoundHubReader(d) != nil)
}

// LedgerBridge is the instrument/risk bridge of the bound ledger: the shared bridge, or the one a Hub carries
// (also a remote one). Nil when the runtime has none.
func (d *RuntimeDeps) LedgerBridge() *SharedOrderBridgeConfig {
	if d.SharedOrderBridge != nil {
		return d.SharedOrderBridge
	}
	if d.HubOrderBridge != nil {
		return &d.HubOrderBridge.Bridge
	}
	return nil
}
