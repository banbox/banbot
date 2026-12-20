package runner

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banbot/execution/dnum"
	fcore "github.com/banbox/banbot/factor/core"
	finputs "github.com/banbox/banbot/factor/inputs"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

// ValidateReplayConfig checks deterministic replay choices without opening an
// input, execution sink or runtime. Ordinary storage may defer its input and
// market-derived execution units until resource assembly. Explicit units are
// checked even when requireExecutionMetadata is false.
func ValidateReplayConfig(c Config, requireExecutionMetadata bool) error {
	return validateReplayConfig(c, requireExecutionMetadata, true)
}

// ValidateStaticConfig checks a draft without inspecting inputs. Archive-derived
// price identities and ranges remain unchecked until the ordinary preflight.
func ValidateStaticConfig(c Config) error {
	return validateReplayConfig(c, false, false)
}

func isStreamFundingPolicy(policy string) bool {
	return policy == "required-stream" || policy == "storage"
}

func validateReplayConfig(c Config, requireExecutionMetadata, checkInputs bool) error {
	if err := c.AccountConfig.validatePaperModel(c.Mode); err != nil {
		return err
	}
	if c.Mode != Research && c.Mode != Weights && c.Mode != Events && c.Mode != Trade {
		return errors.New("runner: unsupported mode")
	}
	if err := c.DecisionConfig.validateSourceEvents(c.Mode, c.SourceEventDecisions); err != nil {
		return err
	}
	if !c.OutputConfig.boundsValid() || !c.DecisionConfig.windowValid() || !c.InputConfig.pricesValid(checkInputs) {
		return errors.New("runner: incomplete bounded replay/price configuration")
	}
	if err := c.InputConfig.validateReplay(c.Mode, c.Manifest.Costs, checkInputs); err != nil {
		return err
	}
	if err := c.OutputConfig.validateLabels(); err != nil {
		return err
	}
	if err := c.AccountConfig.validateCapital(); err != nil {
		return err
	}
	if err := c.OutputConfig.validateIdentity(); err != nil {
		return err
	}
	if err := c.OutputConfig.validateResearchOptions(); err != nil {
		return err
	}
	_, combo, err := compileDecision(c)
	if err != nil {
		return err
	}
	if len(c.Manifest.Labels) == 0 && (c.Mode == Research || research.IsHistoryMethod(combo.Method)) {
		return errors.New("runner: research and history-IC require executable-return labels")
	}
	if _, err := ResolveDecisionPortfolio(c); err != nil {
		return err
	}
	if err := c.InputConfig.validateRanges(checkInputs); err != nil {
		return err
	}
	if err := c.AccountConfig.validateOptions(c.Mode); err != nil {
		return err
	}
	if err := c.InputConfig.validateSettlement(c.Mode); err != nil {
		return err
	}
	return c.AccountConfig.validateExecution(c.Mode, requireExecutionMetadata, c.Manifest.Currency, c.Snapshot)
}

// validatePaperModel rejects an explicit paper fill model outside Events mode.
func (a AccountConfig) validatePaperModel(mode Mode) error {
	if err := a.Execution.PaperFillModel.Validate(); err != nil {
		return err
	}
	if a.Execution.PaperFillModel != "" && mode != Events {
		return errors.New("runner: explicit paper fill model requires Events mode")
	}
	return nil
}

// validateCapital checks the strategy and account capital values.
func (a AccountConfig) validateCapital() error {
	if a.InitialNAV <= 0 || !stats.IsFinite(a.InitialNAV) || a.AccountInitialNAV < 0 || !stats.IsFinite(a.AccountInitialNAV) {
		return errors.New("runner: invalid replay capital")
	}
	return nil
}

// validateOptions allows cash options only under paper Events accounting.
func (a AccountConfig) validateOptions(mode Mode) error {
	for _, i := range a.Execution.Instruments {
		if i.IsOption() && mode != Events {
			return errors.New("runner: cash options require Events paper accounting; Weights and live Trade unsupported")
		}
	}
	return nil
}

// validateExecution checks the paper execution units and risk limits of Events/Trade replays against the
// manifest currency and the snapshot SID map and universe.
func (a AccountConfig) validateExecution(mode Mode, requireExecutionMetadata bool, currency string, snap fcore.SnapshotSpec) error {
	if mode != Events && mode != Trade {
		return nil
	}
	e := a.Execution
	if e.HistoryPath != "" && (mode == Trade || e.StorePath != "" || e.SenderLeaseDir != "" || !filepath.IsAbs(e.HistoryPath)) {
		return errors.New("runner: cold history requires simulated memory execution and an absolute path")
	}
	if (e.StorePath == "") != (e.SenderLeaseDir == "") {
		return errors.New("runner: durable paper replay needs both store and lease paths")
	}
	if !requireExecutionMetadata && len(e.Instruments) == 0 {
		return nil
	}
	if a.AccountInitialNAV > 0 && a.AccountInitialNAV < a.InitialNAV {
		return errors.New("runner: account capital is smaller than strategy capital")
	}
	if len(e.Instruments) == 0 || !e.MarginRate.IsPositive() || e.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !e.MaxAccountMargin.IsPositive() || !e.MaxVirtualGross.IsPositive() || !e.StrategyGrossLimit.IsPositive() {
		return errors.New("runner: paper execution requires instrument units and risk limits")
	}
	seen := map[string]bool{}
	for sid, unit := range e.Instruments {
		if err := unit.Validate(); err != nil {
			return err
		}
		if sid <= 0 || seen[unit.ID] || unit.SettlementCurrency != currency || snap.SIDMap[sid] != "" && snap.SIDMap[sid] != unit.ID {
			return fmt.Errorf("runner: execution SID %d has conflicting instrument identity or currency", sid)
		}
		seen[unit.ID] = true
	}
	for _, sids := range [][]int32{snap.Universe.Investable, snap.Universe.Tracked} {
		for _, sid := range sids {
			if _, exists := e.Instruments[sid]; !exists {
				return fmt.Errorf("runner: missing execution instrument SID %d", sid)
			}
		}
	}
	return nil
}

// validateSourceEvents checks source-event decisions against mode, cadence delay and the factor source.
func (d DecisionConfig) validateSourceEvents(mode Mode, sourceEvents bool) error {
	if sourceEvents && (mode == Trade || d.DecisionDelayMS != 0 || d.Factor.Source == "" || d.Factor.TimeFrame == "") {
		return errors.New("runner: source-event decisions require historical Research/Weights/Events, an explicit factor source/timeframe and zero decision delay")
	}
	return nil
}

// windowValid reports whether the decision cadence and execution window are usable.
func (d DecisionConfig) windowValid() bool {
	return d.DecisionInterval > 0 && d.DecisionDelayMS >= 0 && d.LatencyMS > 0 && d.ExpiryMS > d.LatencyMS && d.LabelWaitMS >= 0
}

// boundsValid reports whether the retention bounds are positive.
func (o OutputConfig) boundsValid() bool { return o.MaxRecords > 0 && o.MaxPending > 0 }

// validateLabels requires executable-return labels that a queue can hold.
func (o OutputConfig) validateLabels() error {
	for _, label := range o.Manifest.Labels {
		if label.Kind != research.ExecutableReturn {
			return errors.New("runner: archival pipeline requires executable-return horizons")
		}
	}
	if len(o.Manifest.Labels) > 0 {
		if _, err := research.NewLabelQueue(o.Manifest.Labels, 1, 1); err != nil {
			return err
		}
	}
	return nil
}

// validateIdentity checks manifest currency, code revision and cost rates.
func (o OutputConfig) validateIdentity() error {
	m := o.Manifest
	if m.Currency == "" || m.CodeRevision == "" || m.Costs.FeeRate < 0 || m.Costs.SlippageRate < 0 || !stats.IsFinite(m.Costs.FeeRate+m.Costs.SlippageRate) {
		return errors.New("runner: invalid replay currency, revision or costs")
	}
	return nil
}

// pricesValid reports whether the price stream is complete when inputs are checked.
func (in InputConfig) pricesValid(checkInputs bool) bool {
	return !checkInputs || in.Prices.Source != "" && in.Prices.TimeFrame != "" && in.Prices.Field != ""
}

// validateReplay checks price timeframe and the funding policy against the input sources.
func (in InputConfig) validateReplay(mode Mode, costs research.CostSpec, checkInputs bool) error {
	if (mode == Events || mode == Trade) && in.Prices.TimeFrame != "" && in.Prices.TimeFrame != "event" && in.Prices.TimeFrame != "1m" {
		return errors.New("runner: events/trade require tick or 1m observable prices")
	}
	archiveFundingPending := !checkInputs && len(in.Chunks) > 0 && costs.FundingPolicy == ""
	if !archiveFundingPending && costs.FundingPolicy != "explicit-zero" && !isStreamFundingPolicy(costs.FundingPolicy) {
		return errors.New("runner: funding must be required-stream, storage or explicit-zero")
	}
	if costs.FundingPolicy == "storage" && len(in.Chunks) > 0 && in.HistoricalInput == nil {
		return errors.New("runner: storage funding policy requires historical storage input")
	}
	if isStreamFundingPolicy(costs.FundingPolicy) && in.FundingSource == "" {
		return errors.New("runner: required funding stream absent")
	}
	return nil
}

// validateRanges checks that the replay ranges of the archive or historical input are ordered.
func (in InputConfig) validateRanges(checkInputs bool) error {
	ranges := in.Chunks
	if in.HistoricalInput != nil {
		if len(in.Chunks) != 0 || in.HistoricalInput.Identity() == "" {
			return errors.New("runner: historical input requires a stable identity and cannot also use archives")
		}
		ranges = in.HistoricalInput.Ranges()
		if len(ranges) == 0 {
			return errors.New("runner: historical input requires replay ranges")
		}
	}
	lastTo := int64(0)
	for _, chunk := range ranges {
		if !checkInputs && chunk.From == 0 && chunk.To == 0 {
			continue
		}
		if chunk.From <= lastTo || chunk.To < chunk.From {
			return errors.New("runner: chunks must have strictly ordered non-overlapping replay ranges")
		}
		lastTo = chunk.To
	}
	return nil
}

// validateSettlement checks the terminal-settlement and option-expiry sources.
func (in InputConfig) validateSettlement(mode Mode) error {
	if in.TerminalSettlementSource != "" && (mode != Events && mode != Weights || in.TerminalSettlementSource == in.Prices.Source || in.TerminalSettlementSource == in.FundingSource || in.TerminalSettlementSource == in.OptionExpirySource) {
		return errors.New("runner: terminal settlement requires distinct explicit source and paper Events or Weights mode")
	}
	if in.OptionExpirySource != "" && (mode != Events || in.OptionExpirySource == in.Prices.Source || in.OptionExpirySource == in.FundingSource) {
		return errors.New("runner: option expiry needs a distinct explicit source and Events mode")
	}
	return nil
}

func ResolveDecisionPortfolio(c Config) (Config, error) {
	if c.Manifest.Portfolio.Builder == "" && c.PortfolioBuilder == nil && c.Expressions == nil && c.Plan == nil {
		c.Manifest.Portfolio.Builder = c.registry().BoundDefinitionBuilder(c.Definition)
	}
	if identity := c.registry().portfolioBuilderIdentity(c.Manifest.Portfolio.Builder); identity != "" {
		if c.Manifest.Portfolio.BuilderConfigHash != "" && c.Manifest.Portfolio.BuilderConfigHash != identity {
			return c, errors.New("runner: portfolio builder identity conflict")
		}
		c.Manifest.Portfolio.BuilderConfigHash = identity
	}
	if err := c.reconcileRollingUniverse(); err != nil {
		return c, err
	}
	if err := c.resolvePortfolioPolicy(); err != nil {
		return c, err
	}
	if err := c.resolvePortfolioBuilder(); err != nil {
		return c, err
	}
	return c, nil
}

// reconcileRollingUniverse normalizes the runner and portfolio rolling
// universe configs and makes them agree (or both absent).
func (c *Config) reconcileRollingUniverse() error {
	if c.RollingUniverse != nil {
		norm, err := finputs.NormalizeRollingUniverseConfig(*c.RollingUniverse)
		if err != nil {
			return err
		}
		if c.Manifest.Portfolio.Universe != nil {
			other, err := finputs.NormalizeRollingUniverseConfig(*c.Manifest.Portfolio.Universe)
			if err != nil {
				return err
			}
			if norm.Enabled() != other.Enabled() || norm.TopN != other.TopN || norm.LookbackDays != other.LookbackDays || norm.LookbackBars != other.LookbackBars || norm.MinListingDays != other.MinListingDays || norm.MinAgeBars != other.MinAgeBars || norm.ReconstituteDays != other.ReconstituteDays || norm.ReconstituteBars != other.ReconstituteBars || norm.Schedule != other.Schedule || !sameSIDStrings(norm.AlwaysInclude, other.AlwaysInclude) {
				return errors.New("runner: conflicting rolling universe configuration between runner and portfolio")
			}
		}
		if norm.Enabled() {
			c.RollingUniverse = &norm
			c.Manifest.Portfolio.Universe = finputs.CloneRollingUniverseConfig(&norm)
		} else {
			c.RollingUniverse = nil
			c.Manifest.Portfolio.Universe = nil
		}
	} else if c.Manifest.Portfolio.Universe != nil {
		norm, err := finputs.NormalizeRollingUniverseConfig(*c.Manifest.Portfolio.Universe)
		if err != nil {
			return err
		}
		if norm.Enabled() {
			c.Manifest.Portfolio.Universe = &norm
			c.RollingUniverse = finputs.CloneRollingUniverseConfig(&norm)
		} else {
			c.Manifest.Portfolio.Universe = nil
		}
	}
	return nil
}

// resolvePortfolioPolicy validates the portfolio policy and resolves its defaults.
func (c *Config) resolvePortfolioPolicy() error {
	if err := c.Manifest.Portfolio.ValidatePolicy(); err != nil {
		return err
	}
	if c.Manifest.Portfolio.EffectivePolicy() != "" {
		policyConfig, err := c.Manifest.Portfolio.PolicyConfig()
		if err != nil {
			return err
		}
		if _, err := c.registry().NewPortfolioPolicy(policyConfig); err != nil {
			return err
		}
		if c.Manifest.Portfolio.Allocation == nil {
			// stays true on a second pass, when the block has been filled in by the first
			c.AllocationDefaulted = true
		}
		c.Manifest.Portfolio, err = c.Manifest.Portfolio.ResolvePolicy()
		if err != nil {
			return err
		}
	}
	return nil
}

// resolvePortfolioBuilder binds a registered custom builder when named and
// validates builder, mode and notional consistency.
func (c *Config) resolvePortfolioBuilder() error {
	customBuilder := c.PortfolioBuilder != nil
	if c.PortfolioBuilder == nil && c.Manifest.Portfolio.Builder != "" && c.Manifest.Portfolio.Builder != "top-bottom-k-v1" {
		var ok bool
		var err error
		c.PortfolioBuilder, ok, err = c.registry().ValidatePortfolioBuilder(c.Manifest.Portfolio.Builder, *c)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("runner: unregistered portfolio builder %q%s", c.Manifest.Portfolio.Builder, scriptHookHint(c.Manifest.Portfolio.Builder, "js-"))
		}
		customBuilder = true
	}
	legacyBuilder := c.Manifest.Portfolio.EffectivePolicy() == "" || c.Manifest.Portfolio.Builder == "top-bottom-k-v1"
	if !customBuilder && legacyBuilder && (c.Manifest.Portfolio.K <= 0 || c.Manifest.Portfolio.LongNotional+c.Manifest.Portfolio.ShortNotional <= 0) {
		return errors.New("runner: top/bottom builder needs positive K and notional")
	}
	if c.PortfolioBuilder != nil && c.Manifest.Portfolio.Builder == "" {
		return errors.New("runner: custom portfolio builder needs versioned manifest identity")
	}
	if c.PortfolioBuilder == nil && c.Manifest.Portfolio.Builder == "" && c.Manifest.Portfolio.EffectivePolicy() == "" {
		c.Manifest.Portfolio.Builder = "top-bottom-k-v1"
	}
	if !customBuilder && c.Manifest.Portfolio.Mode != fportfolio.Full && c.Manifest.Portfolio.Mode != fportfolio.Patch {
		return errors.New("runner: invalid portfolio mode")
	}
	if c.Manifest.Portfolio.LongNotional < 0 || c.Manifest.Portfolio.ShortNotional < 0 || !stats.IsFinite(c.Manifest.Portfolio.LongNotional+c.Manifest.Portfolio.ShortNotional) {
		return errors.New("runner: invalid portfolio notional fractions")
	}
	return nil
}

func sameSIDStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
