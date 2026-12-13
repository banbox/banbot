package hub

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The Hub command surface is split into capability interfaces. *Hub (the owner, keyed by AccountKey), *HubClient
// (Unix socket) and *LocalHubPort (same process) all implement HubAccountAPI with identical signatures, so a
// robot behaves the same over either transport and can be tested against any of them. Settle-event delivery
// (SettlePort) differs by design: the Hub applies an envelope, a client delivers one event.

// HubOrders submits and reads the account's pending-order commands.
type HubOrders interface {
	ApplyPendingCommand(ctx context.Context, account ledger.AccountKey, command account.PendingCommand) (int64, error)
	ApplyTimeSeriesExit(ctx context.Context, account ledger.AccountKey, command account.TimeSeriesExitCommand) ([]account.TimeSeriesExitResult, error)
	BindTimeSeriesTakeover(ctx context.Context, account ledger.AccountKey, binding account.TimeSeriesTakeoverBinding) error
	PendingOrders(ctx context.Context, account ledger.AccountKey) ([]ledger.PendingDefinition, error)
}

// HubQueries are the read-only account views.
type HubQueries interface {
	Snapshot(ctx context.Context, account ledger.AccountKey) (ledger.AccountSnapshot, error)
	VisibleQuote(ctx context.Context, account ledger.AccountKey, instrument string) (ledger.VisibleQuote, error)
	DefaultLimitPrice(ctx context.Context, account ledger.AccountKey, instrument string, side ledger.OrderSide, seconds int) (float64, error)
	TimeSeriesProjection(ctx context.Context, account ledger.AccountKey, request account.TimeSeriesProjectionRequest) (account.TimeSeriesProjectionPage, error)
	AdvanceProjection(ctx context.Context, account ledger.AccountKey, name string, through int64) error
}

// HubPolicies are the writer fencing and the account-level policies.
type HubPolicies interface {
	ClaimStrategyWriter(ctx context.Context, account ledger.AccountKey, request account.StrategyWriterClaim) (account.StrategyWriterLease, error)
	WriterLease(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (HubWriterLease, error)
	SetLossStopPolicy(ctx context.Context, account ledger.AccountKey, policy store.LossStopPolicy) error
	LossStopStatus(ctx context.Context, account ledger.AccountKey) (store.LossStopStatus, error)
	SetAdmissionPolicy(ctx context.Context, account ledger.AccountKey, registrant string, policy store.AdmissionPolicy) error
	AdmissionStatus(ctx context.Context, account ledger.AccountKey) (store.AdmissionStatus, error)
}

// HubPort is the robot-side command/query surface of a Hub account: exactly what biz.HubOrderMgr and
// biz.HubAccountReader use.
type HubPort interface {
	HubOrders
	HubQueries
	HubPolicies
}

// HubOperations is the rest of the owner surface used by the entry hosts, the dashboard and the strategy
// runners: registration, strategy targets and policy batches, recovery, risk and the order-halt controls.
type HubOperations interface {
	Register(ctx context.Context, request HubAccountRegistration) error
	RegisterContributor(ctx context.Context, account ledger.AccountKey, request account.HubContributorRegistration) error
	RebalanceStrategy(ctx context.Context, account ledger.AccountKey, request account.StrategyRebalance, nowMS int64) error
	ResumeStrategyTarget(ctx context.Context, account ledger.AccountKey, request HubTargetResume) (HubTargetRecovery, error)
	ProjectionEvents(ctx context.Context, account ledger.AccountKey, name string, limit int) ([]store.CommittedEvent, error)
	ObservePendingFeed(ctx context.Context, account ledger.AccountKey, observation account.PendingFeedObservation) (bool, error)
	RecoveryStatuses(ctx context.Context) ([]HubRecoveryStatus, error)
	DashboardStatus(ctx context.Context, account ledger.AccountKey, checkpoint int64) (account.DashboardAccountStatus, error)
	DashboardTargets(ctx context.Context, account ledger.AccountKey) (*DashboardTargetPlan, error)
	OrderHaltStatus(ctx context.Context, account ledger.AccountKey) (store.OrderHalt, error)
	ResetOrderHalt(ctx context.Context, account ledger.AccountKey, by string) error
	AccountRisk(ctx context.Context, account ledger.AccountKey) (ledger.PortfolioRisk, error)
	StrategyTotals(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (store.StrategyTotals, error)
	InstrumentSettled(ctx context.Context, account ledger.AccountKey, instrument ledger.Instrument, option bool) (bool, error)
	AcceptPolicyBatch(ctx context.Context, account ledger.AccountKey, request account.PolicyAcceptance) (account.PolicyReceipt, error)
	CancelPolicyEntries(ctx context.Context, account ledger.AccountKey, request store.HubPolicyEntriesCancel) error
	PolicyEvidence(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (account.PolicyEvidence, error)
	ResumePolicy(ctx context.Context, account ledger.AccountKey, request HubPolicyResume) (account.PolicyReceipt, bool, error)
}

// HubAccountAPI is the full account command surface.
type HubAccountAPI interface {
	HubPort
	HubOperations
}

var (
	_ HubAccountAPI = (*Hub)(nil)
	_ HubAccountAPI = (*HubClient)(nil)
	_ HubAccountAPI = (*LocalHubPort)(nil)
)

// LocalHubPort serves a Hub hosted in this process without a transport: a call runs the command's Hub handler
// directly on deep copies of the request and the response (hub_clone.go), so no pointer, slice or map is shared
// with the owner, and the same failure mapping as the socket (venue minimum, allowlisted rejections, recovery
// flags, generic failure without error text) is applied by the shared route code. A request is not size-capped
// (there is no body). Close releases nothing; the Hub stays owned by its host.
type LocalHubPort struct {
	*HubClient
	core *HubCore
}

// NewLocalHubPort returns nil for a nil hub.
func NewLocalHubPort(hub *Hub) *LocalHubPort {
	if hub == nil {
		return nil
	}
	core := &HubCore{hub: hub}
	return &LocalHubPort{HubClient: &HubClient{local: core}, core: core}
}

// SetErrorObserver is the in-process counterpart of HubServer.SetErrorObserver.
func (p *LocalHubPort) SetErrorObserver(observe func(path string, err error)) {
	p.core.SetErrorObserver(observe)
}
