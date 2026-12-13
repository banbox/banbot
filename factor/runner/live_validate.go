package runner

import (
	"errors"
	"fmt"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
)

// ValidateLiveConfig checks live decisions without creating sessions, borrowing
// an account or consulting a venue. Capital comes from the reconciled sink;
// live definitions are not restricted to archival return-label pipelines.
func ValidateLiveConfig(c Config) error {
	plan, combo, err := compileLiveDecision(c)
	if err != nil {
		return err
	}
	c, err = ResolveDecisionPortfolio(c)
	if err != nil {
		return err
	}
	c.Manifest.ExecutionMode = "trade"
	c.Manifest.LatencyAssumption = fmt.Sprintf("live completion clock; observable event after decision+%dms", c.LatencyMS)
	c.Manifest = decisionManifestSpec(c, plan, combo)
	_, err = research.BuildManifest(c.Manifest)
	return err
}

func compileLiveDecision(c Config) (*fcore.Plan, research.ComboSpec, error) {
	var combo research.ComboSpec
	if err := c.AccountConfig.validateLive(); err != nil {
		return nil, combo, err
	}
	if err := c.InputConfig.validateLive(); err != nil {
		return nil, combo, err
	}
	if err := c.AccountConfig.validateLiveInstruments(); err != nil {
		return nil, combo, err
	}
	if err := c.DecisionConfig.validateLive(); err != nil {
		return nil, combo, err
	}
	if err := c.InputConfig.validateLiveFunding(c.Manifest.Costs); err != nil {
		return nil, combo, err
	}
	method := c.Combo.Method
	if method == "" && c.Expressions != nil {
		method = c.Expressions.Combine.Method
	}
	if research.IsHistoryMethod(method) {
		return nil, combo, errLiveHistoryIC
	}
	plan, combo, err := compileDecision(c)
	if err != nil {
		return nil, combo, err
	}
	if research.IsHistoryMethod(combo.Method) {
		return nil, combo, errLiveHistoryIC
	}
	return plan, combo, nil
}

var errLiveHistoryIC = errors.New("runner: live history-IC requires an explicit matured history provider; use fixed/equal")

// validateLive rejects paper-only execution features in a live run.
func (a AccountConfig) validateLive() error {
	if a.Execution.PaperFillModel != "" {
		return errors.New("runner: paper fill models cannot configure live execution")
	}
	return nil
}

// validateLiveInstruments rejects cash options and spot units, which have no live venue adapter.
func (a AccountConfig) validateLiveInstruments() error {
	for _, instrument := range a.Execution.Instruments {
		if instrument.IsOption() || instrument.Option != nil {
			return errors.New("runner: live cash options require a venue-specific exercise and settlement adapter")
		}
		if instrument.IsSpot() {
			return errors.New("runner: live spot execution requires a spot balance reconciliation adapter")
		}
	}
	if a.Execution.HistoryPath != "" {
		return errors.New("runner: cold execution history is supported only by simulated replay")
	}
	return nil
}

// validateLive rejects historical-only input sources in a live run.
func (in InputConfig) validateLive() error {
	if in.TerminalSettlementSource != "" {
		return errors.New("runner: terminal settlement is historical paper only")
	}
	if in.OptionExpirySource != "" {
		return errors.New("runner: option expiry is supported only by paper Events replay")
	}
	if in.SourceEventDecisions {
		return errors.New("runner: source-event decisions are historical only")
	}
	return nil
}

// validateLiveFunding requires an explicit live funding policy and its stream.
func (in InputConfig) validateLiveFunding(costs research.CostSpec) error {
	if costs.FundingPolicy == "required-stream" && in.FundingSource == "" {
		return errors.New("runner: live funding stream absent")
	}
	if costs.FundingPolicy != "required-stream" && costs.FundingPolicy != "explicit-zero" {
		return errors.New("runner: explicit live funding policy required")
	}
	return nil
}

// validateLive checks the live decision cadence, execution window and shared computation identity.
func (d DecisionConfig) validateLive() error {
	if d.ComputationGroup != nil && (d.ComputationContext.DataNamespace == "" || d.ComputationContext.ClockDomain == "" || d.ComputationContext.SamplingIdentity == "") {
		return errors.New("runner: live shared computation needs data namespace, clock and sampling identity")
	}
	if d.DecisionInterval <= 0 || d.DecisionDelayMS < 0 || d.LatencyMS <= 0 || d.ExpiryMS <= d.LatencyMS {
		return errors.New("runner: live requires a valid decision cadence and execution window")
	}
	return nil
}
