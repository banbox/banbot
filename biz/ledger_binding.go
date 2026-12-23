package biz

import (
	"encoding/json"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"

	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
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
func (l DashboardLedger) OrderHalt(ctx context.Context) (halt exacct.OrderHalt, ok bool) {
	if l.owner != nil {
		return l.owner.Service().OrderHalt(), true
	}
	if hub, can := l.Hub.(interface {
		OrderHaltStatus(context.Context, ledger.AccountKey) (exacct.OrderHalt, error)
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

// RiskFreeze reads the recorded cause of the bound account's risk freeze; nil when none is known.
func (l DashboardLedger) RiskFreeze(ctx context.Context) *exacct.RiskFreeze {
	if l.owner != nil {
		rec, err := l.owner.Service().AccountStore.LoadRiskFreeze(ctx)
		if err != nil || rec.Source == "" {
			return nil
		}
		return &rec
	}
	if hub, ok := l.Hub.(interface {
		DashboardStatus(context.Context, ledger.AccountKey, int64) (account.DashboardAccountStatus, error)
	}); ok {
		if state, err := hub.DashboardStatus(ctx, l.Account, 0); err == nil {
			return state.RiskFreeze
		}
	}
	return nil
}

// ExitAlerts reads the exit orders the venue cancelled or refused (execution/store.ExitAlert), oldest first.
func (l DashboardLedger) ExitAlerts(ctx context.Context) []exacct.ExitAlert {
	if l.owner != nil {
		alerts, _ := l.owner.Service().AccountStore.LoadExitAlerts(ctx)
		return alerts
	}
	if hub, ok := l.Hub.(interface {
		DashboardStatus(context.Context, ledger.AccountKey, int64) (account.DashboardAccountStatus, error)
	}); ok {
		if state, err := hub.DashboardStatus(ctx, l.Account, 0); err == nil {
			return state.ExitAlerts
		}
	}
	return nil
}

// UnfreezeRisk re-verifies the bound account and lifts its risk freeze. bound is false when no execution
// account supports it.
func (l DashboardLedger) UnfreezeRisk(ctx context.Context, by string) (bound bool, err error) {
	if l.owner != nil {
		return true, l.owner.Unfreeze(ctx, by)
	}
	hub, ok := l.Hub.(interface {
		UnfreezeRisk(context.Context, ledger.AccountKey, string) error
	})
	if !ok {
		return false, nil
	}
	return true, hub.UnfreezeRisk(ctx, l.Account, by)
}

// AlignExchange previews (apply false) or applies the alignment of the bound account's ledger with the exchange.
// bound is false when no execution account supports it.
func (l DashboardLedger) AlignExchange(ctx context.Context, apply bool, digest, by string) (out exacct.Alignment, bound bool, err error) {
	if l.owner != nil {
		if apply {
			out, err = l.owner.ApplyAlignment(ctx, digest, by)
		} else {
			out, err = l.owner.PreviewAlignment(ctx)
		}
		return out, true, err
	}
	hub, ok := l.Hub.(interface {
		AlignExchange(context.Context, ledger.AccountKey, bool, string, string) (exacct.Alignment, error)
	})
	if !ok {
		return out, false, nil
	}
	out, err = hub.AlignExchange(ctx, l.Account, apply, digest, by)
	return out, true, err
}

// ExchangeData reads what the exchange holds about the account through its owner's venue session: the embedded
// account directly, a Hub one through the Hub RPC. bound is false when neither can.
func (l DashboardLedger) ExchangeData(ctx context.Context, request core.ExchangeDataRequest) (out json.RawMessage, bound bool, err error) {
	if l.owner != nil {
		out, err = l.owner.ReadExchangeData(ctx, request)
		return out, true, err
	}
	hub, ok := l.Hub.(interface {
		ReadExchangeData(context.Context, ledger.AccountKey, core.ExchangeDataRequest) (json.RawMessage, error)
	})
	if !ok {
		return nil, false, nil
	}
	out, err = hub.ReadExchangeData(ctx, l.Account, request)
	return out, true, err
}

// EntryGate reads the merged entry gate of the bound account: the embedded one directly, a Hub one through the
// Hub RPC. ok is false when no account is bound or the Hub does not answer.
func (l DashboardLedger) EntryGate(ctx context.Context) (gate exacct.EntryGateStatus, ok bool) {
	if l.owner != nil {
		g, err := l.owner.Service().EntryGateStatus(ctx)
		return g, err == nil
	}
	if hub, can := l.Hub.(interface {
		EntryGateStatus(context.Context, ledger.AccountKey) (exacct.EntryGateStatus, error)
	}); can {
		if g, err := hub.EntryGateStatus(ctx, l.Account); err == nil {
			return g, true
		}
	}
	return gate, false
}

// SetEntryGate closes or opens the operator entry gate. bound is false when no execution account supports it.
func (l DashboardLedger) SetEntryGate(ctx context.Context, closed bool, by, note string) (gate exacct.EntryGateStatus, bound bool, err error) {
	if l.owner != nil {
		gate, err = l.owner.Service().SetEntryGate(ctx, closed, by, note)
		return gate, true, err
	}
	hub, ok := l.Hub.(interface {
		SetEntryGate(context.Context, ledger.AccountKey, bool, string, string) (exacct.EntryGateStatus, error)
	})
	if !ok {
		return gate, false, nil
	}
	gate, err = hub.SetEntryGate(ctx, l.Account, closed, by, note)
	return gate, true, err
}

// Targets reads the latest factor target plan of the bound account; nil when unavailable.
func (l DashboardLedger) Targets(ctx context.Context) *exacct.DashboardTargetPlan {
	if l.owner != nil {
		if view, err := l.owner.LatestPlan(ctx); err == nil {
			return &exacct.DashboardTargetPlan{DecisionMS: view.DecisionMS, Targets: view.Targets, CarriedTargets: view.CarriedTargets}
		}
	}
	if hub, ok := l.Hub.(interface {
		DashboardTargets(context.Context, ledger.AccountKey) (*exacct.DashboardTargetPlan, error)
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
