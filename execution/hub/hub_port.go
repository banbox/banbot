package hub

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The capability interfaces (HubOrders, HubQueries, HubPolicies, HubPort and the keyless Orders, Query, Policy,
// Projection of one borrowed account) are defined in execution/account, the consumer-facing boundary; biz depends
// on them only. *Hub (the owner, keyed by AccountKey), *HubClient (Unix socket) and *LocalHubPort (same process)
// implement HubAccountAPI with identical signatures, so a robot behaves the same over either transport. Settle-event
// delivery (SettlePort) differs by design: the Hub applies an envelope, a client delivers one event.

type (
	HubOrders   = account.HubOrders
	HubQueries  = account.HubQueries
	HubPolicies = account.HubPolicies
	HubPort     = account.HubPort
)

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
	UnfreezeRisk(ctx context.Context, account ledger.AccountKey, by string) error
	ReadExchangeData(ctx context.Context, account ledger.AccountKey, request core.ExchangeDataRequest) (json.RawMessage, error)
	AlignExchange(ctx context.Context, account ledger.AccountKey, apply bool, digest, by string) (account.Alignment, error)
	EntryGateStatus(ctx context.Context, account ledger.AccountKey) (store.EntryGateStatus, error)
	SetEntryGate(ctx context.Context, account ledger.AccountKey, closed bool, by, note string) (store.EntryGateStatus, error)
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
	_ HubAccountAPI            = (*Hub)(nil)
	_ HubAccountAPI            = (*HubClient)(nil)
	_ HubAccountAPI            = (*LocalHubPort)(nil)
	_ account.HubPort          = (*Hub)(nil)
	_ account.HubPort          = (*HubClient)(nil)
	_ account.HubPort          = (*LocalHubPort)(nil)
	_ account.StrategyHub      = (*HubClient)(nil)
	_ account.StrategyHub      = (*LocalHubPort)(nil)
	_ account.RecoveryReporter = (*Hub)(nil)
	_ account.RecoveryReporter = (*HubClient)(nil)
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

// IsNil reports a nil port (account.Nilable).
func (p *LocalHubPort) IsNil() bool { return p == nil }

// InProcess marks the port as served by a Hub of this process (account.InProcessPort).
func (p *LocalHubPort) InProcess() {}

// IsNil reports a nil client (account.Nilable).
func (c *HubClient) IsNil() bool { return c == nil }

// SetErrorObserver is the in-process counterpart of HubServer.SetErrorObserver.
func (p *LocalHubPort) SetErrorObserver(observe func(path string, err error)) {
	p.core.SetErrorObserver(observe)
}
