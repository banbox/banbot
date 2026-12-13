package faccount

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

// AccountQueries exposes committed execution facts without borrowing an owner,
// opening its store, or installing process-local quote/risk callbacks.
type AccountQueries interface {
	Snapshot(context.Context) (ledger.AccountSnapshot, error)
	AccountRisk(context.Context, int64) (ledger.PortfolioRisk, error)
	StrategyTotals(context.Context, ledger.StrategyID) (store.StrategyTotals, error)
	PolicyEvidenceContext(context.Context, ledger.StrategyID) (account.PolicyEvidence, error)
	TerminalSettled(context.Context, ledger.Instrument) (bool, error)
	OptionSettled(context.Context, ledger.Instrument) (bool, error)
}

type AccountCommands interface {
	RebalanceStrategyContext(context.Context, account.StrategyRebalance, int64) error
	AcceptPolicyBatchContext(context.Context, account.PolicyAcceptance, int64) (account.PolicyReceipt, error)
	ResumePolicyContext(context.Context, ledger.StrategyID, string, string, int64) (account.PolicyReceipt, bool, error)
	CancelPolicyEntriesContext(context.Context, ledger.StrategyID, []string, int64) error
}

type AccountApplication interface {
	AccountQueries
	AccountCommands
}

type TargetRecoveryApplication interface {
	ResumeStrategyTargetContext(context.Context, ledger.StrategyID, string, string) (hub.HubTargetRecovery, error)
}

type accountTargetCheckpoint struct {
	Version int
	Spec    fportfolio.PortfolioSpec
	Targets map[int32]float64
}

func (s *AccountSink) restoreTargetState(body json.RawMessage) error {
	if len(body) == 0 {
		return nil
	}
	var checkpoint accountTargetCheckpoint
	if err := json.Unmarshal(body, &checkpoint); err != nil {
		return err
	}
	if checkpoint.Version != 1 || checkpoint.Spec.AccountID != s.AccountID || checkpoint.Spec.StrategyID != s.StrategyID || checkpoint.Spec.Budget.Currency != s.Currency {
		return errors.New("runner: invalid execution target source checkpoint")
	}
	var err error
	s.Previous, err = fportfolio.NewTargetPortfolio(checkpoint.Spec, checkpoint.Targets)
	return err
}

var _ AccountApplication = (*account.SharedAccountBorrow)(nil)

func (s *AccountSink) application() AccountApplication {
	if s.Application != nil {
		return s.Application
	}
	return s.Account
}

func (s *AccountSink) validateApplication(ctx context.Context) error {
	if s.Application == nil && s.Account == nil {
		return errors.New("runner: execution application is required")
	}
	if s.Application != nil {
		if s.Account != nil || s.Paper != nil || s.VisibleQuote == nil || s.Clock == nil {
			return errors.New("runner: remote execution forbids a local sender or paper adapter and requires owner quotes")
		}
		evidence, err := s.Application.PolicyEvidenceContext(ctx, ledger.StrategyID(s.StrategyID))
		if err != nil {
			return err
		}
		if _, ok := evidence.Snapshot.SyntheticStrategyCash[ledger.StrategyID(s.StrategyID)]; !ok {
			return errors.New("runner: execution contributor is not registered")
		}
	}
	return nil
}
