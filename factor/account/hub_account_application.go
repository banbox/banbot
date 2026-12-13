package faccount

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// HubAccountApplication owns one robot session's writer lease, not an account
// sender. WriterID must be unique to this session; reconnects reuse this object.
type HubAccountApplication struct {
	client   account.StrategyHub
	account  ledger.AccountKey
	strategy ledger.StrategyID
	epoch    uint64
	mu       sync.Mutex
	sequence uint64
	commands map[string]uint64
}

var _ AccountApplication = (*HubAccountApplication)(nil)

func (*HubAccountApplication) ExecutionOwnsFunding() bool { return true }

func hubNil(h account.StrategyHub) bool { return account.StrategyHubNil(h) }

func NewHubAccountApplication(ctx context.Context, client account.StrategyHub, account ledger.AccountKey, claim account.StrategyWriterClaim) (*HubAccountApplication, error) {
	if hubNil(client) {
		return nil, errors.New("runner: hub client is required")
	}
	lease, err := client.ClaimStrategyWriter(ctx, account, claim)
	if err != nil {
		return nil, err
	}
	return &HubAccountApplication{client: client, account: account, strategy: claim.Strategy, epoch: lease.Epoch, commands: map[string]uint64{}}, nil
}

// NewHubAccountSink binds a strategy to an already registered hub contributor.
// Account credentials, risk registration and data/private streams stay at hub. clock is the runtime completion
// clock (millisecond epoch) that dates quote freshness.
func NewHubAccountSink(ctx context.Context, client account.StrategyHub, account ledger.AccountKey, claim account.StrategyWriterClaim, config Spec, clock func() int64) (*AccountSink, error) {
	if account.Account != config.AccountID || account.SettlementDomain != config.Currency || string(claim.Strategy) != config.StrategyID || len(config.Execution.Instruments) == 0 {
		return nil, errors.New("runner: hub sink account, strategy, currency or instruments mismatch")
	}
	for _, instrument := range config.Execution.Instruments {
		if err := instrument.Validate(); err != nil {
			return nil, err
		}
		if instrument.SettlementCurrency != account.SettlementDomain {
			return nil, errors.New("runner: hub sink instrument settlement mismatch")
		}
	}
	application, err := NewHubAccountApplication(ctx, client, account, claim)
	if err != nil {
		return nil, err
	}
	sink := &AccountSink{Application: application, AccountID: config.AccountID, StrategyID: config.StrategyID, Currency: config.Currency, Instruments: config.Execution.Instruments, PolicySIDMap: config.SIDMap, AuthoritativeFunding: true, QuoteTTLMS: config.DecisionInterval + config.ExpiryMS, Clock: clock}
	sink.VisibleQuote = func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return application.client.VisibleQuote(ctx, application.account, id)
	}
	if err := sink.validateApplication(ctx); err != nil {
		return nil, err
	}
	return sink, nil
}

func (a *HubAccountApplication) commandSequence(id string) (uint64, error) {
	if sequence, ok := a.commands[id]; ok {
		return sequence, nil
	}
	if a.sequence == math.MaxUint64 {
		return 0, errors.New("runner: hub writer sequence exhausted")
	}
	a.sequence++
	a.commands[id] = a.sequence
	return a.sequence, nil
}

func (a *HubAccountApplication) Snapshot(ctx context.Context) (ledger.AccountSnapshot, error) {
	return a.client.Snapshot(ctx, a.account)
}

func (a *HubAccountApplication) AccountRisk(ctx context.Context, _ int64) (ledger.PortfolioRisk, error) {
	return a.client.AccountRisk(ctx, a.account)
}

func (a *HubAccountApplication) StrategyTotals(ctx context.Context, strategy ledger.StrategyID) (account.StrategyTotals, error) {
	if strategy != a.strategy {
		return account.StrategyTotals{}, errors.New("runner: hub sink contributor mismatch")
	}
	return a.client.StrategyTotals(ctx, a.account, strategy)
}

func (a *HubAccountApplication) PolicyEvidenceContext(ctx context.Context, strategy ledger.StrategyID) (account.PolicyEvidence, error) {
	if strategy != a.strategy {
		return account.PolicyEvidence{}, errors.New("runner: hub sink contributor mismatch")
	}
	return a.client.PolicyEvidence(ctx, a.account, strategy)
}

func (a *HubAccountApplication) TerminalSettled(ctx context.Context, instrument ledger.Instrument) (bool, error) {
	return a.client.InstrumentSettled(ctx, a.account, instrument, false)
}

func (a *HubAccountApplication) OptionSettled(ctx context.Context, instrument ledger.Instrument) (bool, error) {
	return a.client.InstrumentSettled(ctx, a.account, instrument, true)
}

func (a *HubAccountApplication) RebalanceStrategyContext(ctx context.Context, request account.StrategyRebalance, _ int64) error {
	if request.Strategy != a.strategy {
		return errors.New("runner: hub sink contributor mismatch")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	sequence, err := a.commandSequence("target:" + request.PlanID)
	if err != nil {
		return err
	}
	request.StrategyEpoch, request.StrategySequence = a.epoch, sequence
	return a.client.RebalanceStrategy(ctx, a.account, request, 0)
}

func (a *HubAccountApplication) AcceptPolicyBatchContext(ctx context.Context, request account.PolicyAcceptance, _ int64) (account.PolicyReceipt, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	sequence, err := a.commandSequence("policy:" + request.ID)
	if err != nil {
		return account.PolicyReceipt{}, err
	}
	request.Updates = append([]account.StrategyRebalance(nil), request.Updates...)
	request.Checkpoints = append([]account.PolicyCheckpoint(nil), request.Checkpoints...)
	for n := range request.Updates {
		if request.Updates[n].Strategy != a.strategy {
			return account.PolicyReceipt{}, errors.New("runner: hub sink contributor mismatch")
		}
		request.Updates[n].StrategyEpoch, request.Updates[n].StrategySequence = a.epoch, sequence
	}
	for n := range request.Checkpoints {
		if request.Checkpoints[n].Strategy != a.strategy {
			return account.PolicyReceipt{}, errors.New("runner: hub sink contributor mismatch")
		}
		request.Checkpoints[n].StrategyEpoch, request.Checkpoints[n].StrategySequence = a.epoch, sequence
	}
	return a.client.AcceptPolicyBatch(ctx, a.account, request)
}

func (a *HubAccountApplication) ResumePolicyContext(ctx context.Context, strategy ledger.StrategyID, id, proposalHash string, _ int64) (account.PolicyReceipt, bool, error) {
	if strategy != a.strategy {
		return account.PolicyReceipt{}, false, errors.New("runner: hub sink contributor mismatch")
	}
	return a.client.ResumePolicy(ctx, a.account, account.HubPolicyResume{Strategy: strategy, ID: id, ProposalHash: proposalHash})
}

func (a *HubAccountApplication) ResumeStrategyTargetContext(ctx context.Context, strategy ledger.StrategyID, id, proposalHash string) (account.HubTargetRecovery, error) {
	if strategy != a.strategy {
		return account.HubTargetRecovery{}, errors.New("runner: hub sink contributor mismatch")
	}
	return a.client.ResumeStrategyTarget(ctx, a.account, account.HubTargetResume{Strategy: strategy, ID: id, ProposalHash: proposalHash})
}

func (a *HubAccountApplication) CancelPolicyEntriesContext(ctx context.Context, strategy ledger.StrategyID, instruments []string, now int64) error {
	if strategy != a.strategy {
		return errors.New("runner: hub sink contributor mismatch")
	}
	instruments = append([]string(nil), instruments...)
	sort.Strings(instruments)
	body, err := json.Marshal(struct {
		Instruments []string
		AtMS        int64
	}{instruments, now})
	if err != nil {
		return err
	}
	id := fmt.Sprintf("factor-cancel:%x", sha256.Sum256(body))
	a.mu.Lock()
	defer a.mu.Unlock()
	sequence, err := a.commandSequence(id)
	if err != nil {
		return err
	}
	return a.client.CancelPolicyEntries(ctx, a.account, account.HubPolicyEntriesCancel{ID: id, Strategy: strategy, StrategyEpoch: a.epoch, StrategySequence: sequence, Instruments: instruments})
}
