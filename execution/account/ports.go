package account

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// Capability interfaces of the execution boundary. The business layer (biz, entry hosts, dashboards) depends on
// these small interfaces and never on the persistence types behind them (store.Store, the book, checkpoints).
//
// Two shapes of the same four capabilities exist:
//
//   - Orders, Query, Policy and Projection address ONE account: *SharedAccountBorrow implements them.
//   - HubOrders, HubQueries, HubPolicies (composed as HubPort) address an account by AccountKey: *hub.Hub (the
//     owner, a multiplexer that routes the key to a borrowed account), *hub.HubClient (Unix socket) and
//     *hub.LocalHubPort (same process) implement them with identical signatures.
//
// Per-tick quote reads stay on a concrete path: Query.VisibleQuote is asserted here, but hot loops hold the
// concrete *SharedAccountBorrow (or the quote closure of the order bridge) rather than dispatching through the
// interface once per tick.

// Orders submits and reads the account's pending-order commands.
type Orders interface {
	ApplyPendingCommand(ctx context.Context, command PendingCommand, now int64) (int64, error)
	ApplyTimeSeriesExit(ctx context.Context, command TimeSeriesExitCommand, now int64) ([]TimeSeriesExitResult, error)
	BindTimeSeriesTakeover(ctx context.Context, binding TimeSeriesTakeoverBinding) error
	PendingOrders(ctx context.Context) ([]ledger.PendingDefinition, error)
}

// Query is the read-only account views: snapshot, quote and risk.
type Query interface {
	Snapshot(ctx context.Context) (ledger.AccountSnapshot, error)
	VisibleQuote(ctx context.Context, instrument string, now int64) (ledger.VisibleQuote, error)
	AccountRisk(ctx context.Context, now int64) (ledger.PortfolioRisk, error)
	AccountView(ctx context.Context, marks ledger.Marks) (ledger.AccountView, error)
}

// Policy is the writer fencing and the account-level policies (loss stop, admission).
type Policy interface {
	ClaimStrategyWriter(ctx context.Context, request StrategyWriterClaim) (StrategyWriterLease, error)
	SetLossStopPolicy(ctx context.Context, policy store.LossStopPolicy) error
	LossStopStatus(ctx context.Context, now int64) (store.LossStopStatus, error)
	SetAdmissionPolicy(ctx context.Context, registrant string, policy store.AdmissionPolicy) error
	AdmissionStatus(ctx context.Context) (store.AdmissionStatus, error)
}

// Projection is the time-series order projection kernel: the folded lots of the account and the cursor advance.
type Projection interface {
	TimeSeriesProjection(ctx context.Context, request TimeSeriesProjectionRequest) (TimeSeriesProjectionPage, error)
	AdvanceProjection(ctx context.Context, name string, through int64) error
}

var (
	_ Orders     = (*SharedAccountBorrow)(nil)
	_ Query      = (*SharedAccountBorrow)(nil)
	_ Policy     = (*SharedAccountBorrow)(nil)
	_ Projection = (*SharedAccountBorrow)(nil)
)

// HubWriterLease is read-only evidence for a fresh session's explicit CAS claim.
type HubWriterLease struct{ Epoch, Sequence, Revision uint64 }

// DashboardTargetPlan is the display subset of the latest accepted account plan.
type DashboardTargetPlan struct {
	DecisionMS     int64
	Targets        []ledger.ExecutableTarget
	CarriedTargets []ledger.ExecutableTarget
}

// HubOrders is Orders addressed by AccountKey.
type HubOrders interface {
	ApplyPendingCommand(ctx context.Context, account ledger.AccountKey, command PendingCommand) (int64, error)
	ApplyTimeSeriesExit(ctx context.Context, account ledger.AccountKey, command TimeSeriesExitCommand) ([]TimeSeriesExitResult, error)
	BindTimeSeriesTakeover(ctx context.Context, account ledger.AccountKey, binding TimeSeriesTakeoverBinding) error
	PendingOrders(ctx context.Context, account ledger.AccountKey) ([]ledger.PendingDefinition, error)
}

// HubQueries is Query (and Projection reads) addressed by AccountKey.
type HubQueries interface {
	Snapshot(ctx context.Context, account ledger.AccountKey) (ledger.AccountSnapshot, error)
	VisibleQuote(ctx context.Context, account ledger.AccountKey, instrument string) (ledger.VisibleQuote, error)
	DefaultLimitPrice(ctx context.Context, account ledger.AccountKey, instrument string, side ledger.OrderSide, seconds int) (float64, error)
	TimeSeriesProjection(ctx context.Context, account ledger.AccountKey, request TimeSeriesProjectionRequest) (TimeSeriesProjectionPage, error)
	AdvanceProjection(ctx context.Context, account ledger.AccountKey, name string, through int64) error
}

// HubPolicies is Policy addressed by AccountKey.
type HubPolicies interface {
	ClaimStrategyWriter(ctx context.Context, account ledger.AccountKey, request StrategyWriterClaim) (StrategyWriterLease, error)
	WriterLease(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (HubWriterLease, error)
	SetLossStopPolicy(ctx context.Context, account ledger.AccountKey, policy store.LossStopPolicy) error
	LossStopStatus(ctx context.Context, account ledger.AccountKey) (store.LossStopStatus, error)
	SetAdmissionPolicy(ctx context.Context, account ledger.AccountKey, registrant string, policy store.AdmissionPolicy) error
	AdmissionStatus(ctx context.Context, account ledger.AccountKey) (store.AdmissionStatus, error)
}

// HubPort is the robot-side command/query surface of a Hub account: exactly what biz.TSOrderMgr and
// biz.HubAccountReader use.
type HubPort interface {
	HubOrders
	HubQueries
	HubPolicies
}

// Nilable is implemented by the transport ports so a typed-nil pointer stored in a HubPort interface is
// detectable without naming the concrete types.
type Nilable interface{ IsNil() bool }

// InProcessPort marks a HubPort that serves a Hub hosted in this process (no transport).
type InProcessPort interface{ InProcess() }

// HubPortNil reports a nil port, including a typed-nil pointer stored in the interface.
func HubPortNil(p HubPort) bool {
	if p == nil {
		return true
	}
	n, ok := p.(Nilable)
	return ok && n.IsNil()
}

// ErrHubRequestFailed / ErrHubOperationFailed are the generic, credential-free failures a robot sees when the
// hub is unreachable or its owner operation failed (typically a transient exchange/network problem). Callers may
// retry. They live here so the business layer can classify them without importing the hub transport.
var (
	// ErrHubAccountNotRegistered: the Hub answered but holds no such account, as after it restarted.
	ErrHubAccountNotRegistered = errors.New("execution: hub account is not registered")
	// ErrHubUnavailable marks a failure of a client that has lost its Hub (hub.HubClient.Keep): the command did
	// nothing and is offered again once the account is registered.
	ErrHubUnavailable     = errors.New("execution: account hub unavailable")
	ErrHubRequestFailed   = errors.New("execution: hub request failed; outcome may require recovery")
	ErrHubOperationFailed = errors.New("execution: hub operation failed; inspect account recovery state before retrying")
)
