package account

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

var errUnknownPaperFillModel = errors.New("execution: unknown paper fill model")

// HubRecoveryStatus is deliberately credential-free. A known account is not
// protected merely because its ledger exists: authentication must be restored.
type HubRecoveryStatus struct {
	Account ledger.AccountKey
	Env     string
	State   string
}

const (
	HubWaitingAuthentication = "waiting_authentication"
	HubAccountInitializing   = "initializing"
	HubAccountActive         = "active"
	HubAccountStopped        = "stopped"
)

// HubTargetResume / HubTargetRecovery / HubPolicyResume are the request and answer of restoring a previously
// accepted immutable strategy command after a robot restart.
type HubTargetResume struct {
	Strategy     ledger.StrategyID
	ID           string
	ProposalHash string
}

type HubTargetRecovery struct {
	Found bool
	State json.RawMessage `json:",omitempty"`
}

func (r HubTargetRecovery) HubSendFailed(err error) bool { return err != nil && r.Found }

type HubPolicyResume struct {
	Strategy     ledger.StrategyID
	ID           string
	ProposalHash string
}

// RecoveryReporter is implemented by a Hub owner or client that lists the recovery state of every known account
// (dashboard status).
type RecoveryReporter interface {
	RecoveryStatuses(ctx context.Context) ([]HubRecoveryStatus, error)
}

// StrategyHub is the slice of a Hub account a factor strategy session uses: the writer-lease claim, reads, the
// strategy rebalance/policy commands and their resume. *hub.HubClient (and *hub.LocalHubPort) implement it.
type StrategyHub interface {
	ClaimStrategyWriter(ctx context.Context, account ledger.AccountKey, request StrategyWriterClaim) (StrategyWriterLease, error)
	Snapshot(ctx context.Context, account ledger.AccountKey) (ledger.AccountSnapshot, error)
	VisibleQuote(ctx context.Context, account ledger.AccountKey, instrument string) (ledger.VisibleQuote, error)
	AccountRisk(ctx context.Context, account ledger.AccountKey) (ledger.PortfolioRisk, error)
	StrategyTotals(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (StrategyTotals, error)
	PolicyEvidence(ctx context.Context, account ledger.AccountKey, strategy ledger.StrategyID) (PolicyEvidence, error)
	InstrumentSettled(ctx context.Context, account ledger.AccountKey, instrument ledger.Instrument, option bool) (bool, error)
	RebalanceStrategy(ctx context.Context, account ledger.AccountKey, request StrategyRebalance, nowMS int64) error
	AcceptPolicyBatch(ctx context.Context, account ledger.AccountKey, request PolicyAcceptance) (PolicyReceipt, error)
	ResumePolicy(ctx context.Context, account ledger.AccountKey, request HubPolicyResume) (PolicyReceipt, bool, error)
	ResumeStrategyTarget(ctx context.Context, account ledger.AccountKey, request HubTargetResume) (HubTargetRecovery, error)
	CancelPolicyEntries(ctx context.Context, account ledger.AccountKey, request HubPolicyEntriesCancel) error
}

// PaperFillModel selects how a simulated venue prices fills; PaperMetrics are its observable counters. Owned
// here so strategy hosts can configure and read a simulated venue without importing execution/venue.
type PaperFillModel string

const (
	PaperMidpoint PaperFillModel = "midpoint"
	PaperBidAsk   PaperFillModel = "bid-ask"
	// PaperMidEntryMarketExit assumes midpoint entry limits fill for research.
	// Actual live execution of midpoint limits is not guaranteed.
	PaperMidEntryMarketExit PaperFillModel = "mid-entry-market-exit"
)

func (m PaperFillModel) Validate() error {
	if m != "" && m != PaperMidpoint && m != PaperBidAsk && m != PaperMidEntryMarketExit {
		return errUnknownPaperFillModel
	}
	return nil
}

type PaperMetrics struct {
	Fills        int
	LastFill     ledger.FillReport
	LastSourceAt int64
}

// StrategyHubNil reports a nil hub, including a typed-nil pointer stored in the interface.
func StrategyHubNil(h StrategyHub) bool {
	if h == nil {
		return true
	}
	n, ok := h.(Nilable)
	return ok && n.IsNil()
}
