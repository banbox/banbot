package runner

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/factor"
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
	if err := c.Execution.PaperFillModel.Validate(); err != nil {
		return err
	}
	if c.Execution.PaperFillModel != "" && c.Mode != Events {
		return errors.New("runner: explicit paper fill model requires Events mode")
	}
	if c.Mode != Research && c.Mode != Weights && c.Mode != Events && c.Mode != Trade {
		return errors.New("runner: unsupported mode")
	}
	if c.SourceEventDecisions && (c.Mode == Trade || c.DecisionDelayMS != 0 || c.Factor.Source == "" || c.Factor.TimeFrame == "") {
		return errors.New("runner: source-event decisions require historical Research/Weights/Events, an explicit factor source/timeframe and zero decision delay")
	}
	if c.MaxRecords <= 0 || c.MaxPending <= 0 || c.DecisionInterval <= 0 || c.DecisionDelayMS < 0 || c.LatencyMS <= 0 || c.ExpiryMS <= c.LatencyMS || c.LabelWaitMS < 0 || checkInputs && (c.Prices.Source == "" || c.Prices.TimeFrame == "" || c.Prices.Field == "") {
		return errors.New("runner: incomplete bounded replay/price configuration")
	}
	if (c.Mode == Events || c.Mode == Trade) && c.Prices.TimeFrame != "" && c.Prices.TimeFrame != "event" && c.Prices.TimeFrame != "1m" {
		return errors.New("runner: events/trade require tick or 1m observable prices")
	}
	archiveFundingPending := !checkInputs && len(c.Chunks) > 0 && c.Manifest.Costs.FundingPolicy == ""
	if !archiveFundingPending && c.Manifest.Costs.FundingPolicy != "explicit-zero" && !isStreamFundingPolicy(c.Manifest.Costs.FundingPolicy) {
		return errors.New("runner: funding must be required-stream, storage or explicit-zero")
	}
	if c.Manifest.Costs.FundingPolicy == "storage" && len(c.Chunks) > 0 && c.HistoricalInput == nil {
		return errors.New("runner: storage funding policy requires historical storage input")
	}
	if isStreamFundingPolicy(c.Manifest.Costs.FundingPolicy) && c.FundingSource == "" {
		return errors.New("runner: required funding stream absent")
	}
	for _, label := range c.Manifest.Labels {
		if label.Kind != research.ExecutableReturn {
			return errors.New("runner: archival pipeline requires executable-return horizons")
		}
	}
	if len(c.Manifest.Labels) > 0 {
		if _, err := research.NewLabelQueue(c.Manifest.Labels, 1, 1); err != nil {
			return err
		}
	}
	if c.InitialNAV <= 0 || math.IsNaN(c.InitialNAV) || math.IsInf(c.InitialNAV, 0) || c.AccountInitialNAV < 0 || math.IsNaN(c.AccountInitialNAV) || math.IsInf(c.AccountInitialNAV, 0) {
		return errors.New("runner: invalid replay capital")
	}
	if c.Manifest.Currency == "" || c.Manifest.CodeRevision == "" || c.Manifest.Costs.FeeRate < 0 || c.Manifest.Costs.SlippageRate < 0 || math.IsNaN(c.Manifest.Costs.FeeRate+c.Manifest.Costs.SlippageRate) || math.IsInf(c.Manifest.Costs.FeeRate+c.Manifest.Costs.SlippageRate, 0) {
		return errors.New("runner: invalid replay currency, revision or costs")
	}
	_, combo, err := compileDecision(c)
	if err != nil {
		return err
	}
	if len(c.Manifest.Labels) == 0 && (c.Mode == Research || research.IsHistoryMethod(combo.Method)) {
		return errors.New("runner: research and history-IC require executable-return labels")
	}
	if _, err := resolveDecisionPortfolio(c); err != nil {
		return err
	}
	ranges := c.Chunks
	if c.HistoricalInput != nil {
		if len(c.Chunks) != 0 || c.HistoricalInput.Identity() == "" {
			return errors.New("runner: historical input requires a stable identity and cannot also use archives")
		}
		ranges = c.HistoricalInput.Ranges()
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
	for _, i := range c.Execution.Instruments {
		if i.IsOption() && c.Mode != Events {
			return errors.New("runner: cash options require Events paper accounting; Weights and live Trade unsupported")
		}
	}
	if c.TerminalSettlementSource != "" && (c.Mode != Events && c.Mode != Weights || c.TerminalSettlementSource == c.Prices.Source || c.TerminalSettlementSource == c.FundingSource || c.TerminalSettlementSource == c.OptionExpirySource) {
		return errors.New("runner: terminal settlement requires distinct explicit source and paper Events or Weights mode")
	}
	if c.OptionExpirySource != "" && (c.Mode != Events || c.OptionExpirySource == c.Prices.Source || c.OptionExpirySource == c.FundingSource) {
		return errors.New("runner: option expiry needs a distinct explicit source and Events mode")
	}
	if c.Mode == Events || c.Mode == Trade {
		if c.Execution.HistoryPath != "" && (c.Mode == Trade || c.Execution.StorePath != "" || c.Execution.SenderLeaseDir != "" || !filepath.IsAbs(c.Execution.HistoryPath)) {
			return errors.New("runner: cold history requires simulated memory execution and an absolute path")
		}
		if (c.Execution.StorePath == "") != (c.Execution.SenderLeaseDir == "") {
			return errors.New("runner: durable paper replay needs both store and lease paths")
		}
		if requireExecutionMetadata || len(c.Execution.Instruments) > 0 {
			if c.AccountInitialNAV > 0 && c.AccountInitialNAV < c.InitialNAV {
				return errors.New("runner: account capital is smaller than strategy capital")
			}
			e := c.Execution
			if len(e.Instruments) == 0 || !e.MarginRate.IsPositive() || e.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !e.MaxAccountMargin.IsPositive() || !e.MaxVirtualGross.IsPositive() || !e.StrategyGrossLimit.IsPositive() {
				return errors.New("runner: paper execution requires instrument units and risk limits")
			}
			seen := map[string]bool{}
			for sid, unit := range e.Instruments {
				if err := unit.Validate(); err != nil {
					return err
				}
				if sid <= 0 || seen[unit.ID] || unit.SettlementCurrency != c.Manifest.Currency || c.Snapshot.SIDMap[sid] != "" && c.Snapshot.SIDMap[sid] != unit.ID {
					return fmt.Errorf("runner: execution SID %d has conflicting instrument identity or currency", sid)
				}
				seen[unit.ID] = true
			}
			for _, sids := range [][]int32{c.Snapshot.Universe.Investable, c.Snapshot.Universe.Tracked} {
				for _, sid := range sids {
					if _, exists := e.Instruments[sid]; !exists {
						return fmt.Errorf("runner: missing execution instrument SID %d", sid)
					}
				}
			}
		}
	}
	return nil
}

func resolveDecisionPortfolio(c Config) (Config, error) {
	if c.Manifest.Portfolio.Builder == "" && c.PortfolioBuilder == nil && c.Expressions == nil && c.Plan == nil {
		c.Manifest.Portfolio.Builder = boundDefinitionBuilder(c.Definition)
	}
	if identity := portfolioBuilderIdentity(c.Manifest.Portfolio.Builder); identity != "" {
		if c.Manifest.Portfolio.BuilderConfigHash != "" && c.Manifest.Portfolio.BuilderConfigHash != identity {
			return c, errors.New("runner: portfolio builder identity conflict")
		}
		c.Manifest.Portfolio.BuilderConfigHash = identity
	}
	if c.RollingUniverse != nil {
		norm, err := factor.NormalizeRollingUniverseConfig(*c.RollingUniverse)
		if err != nil {
			return c, err
		}
		if c.Manifest.Portfolio.Universe != nil {
			other, err := factor.NormalizeRollingUniverseConfig(*c.Manifest.Portfolio.Universe)
			if err != nil {
				return c, err
			}
			if norm.Enabled() != other.Enabled() || norm.TopN != other.TopN || norm.LookbackDays != other.LookbackDays || norm.LookbackBars != other.LookbackBars || norm.MinListingDays != other.MinListingDays || norm.MinAgeBars != other.MinAgeBars || norm.ReconstituteDays != other.ReconstituteDays || norm.ReconstituteBars != other.ReconstituteBars || norm.Schedule != other.Schedule || !sameSIDStrings(norm.AlwaysInclude, other.AlwaysInclude) {
				return c, errors.New("runner: conflicting rolling universe configuration between runner and portfolio")
			}
		}
		if norm.Enabled() {
			c.RollingUniverse = &norm
			c.Manifest.Portfolio.Universe = factor.CloneRollingUniverseConfig(&norm)
		} else {
			c.RollingUniverse = nil
			c.Manifest.Portfolio.Universe = nil
		}
	} else if c.Manifest.Portfolio.Universe != nil {
		norm, err := factor.NormalizeRollingUniverseConfig(*c.Manifest.Portfolio.Universe)
		if err != nil {
			return c, err
		}
		if norm.Enabled() {
			c.Manifest.Portfolio.Universe = &norm
			c.RollingUniverse = factor.CloneRollingUniverseConfig(&norm)
		} else {
			c.Manifest.Portfolio.Universe = nil
		}
	}
	if err := c.Manifest.Portfolio.ValidatePolicy(); err != nil {
		return c, err
	}
	if c.Manifest.Portfolio.EffectivePolicy() != "" {
		policyConfig, err := c.Manifest.Portfolio.PolicyConfig()
		if err != nil {
			return c, err
		}
		if _, err := NewPortfolioPolicy(policyConfig); err != nil {
			return c, err
		}
		c.Manifest.Portfolio, err = c.Manifest.Portfolio.ResolvePolicy()
		if err != nil {
			return c, err
		}
	}
	customBuilder := c.PortfolioBuilder != nil
	if c.PortfolioBuilder == nil && c.Manifest.Portfolio.Builder != "" && c.Manifest.Portfolio.Builder != "top-bottom-k-v1" {
		var ok bool
		var err error
		c.PortfolioBuilder, ok, err = validatePortfolioBuilder(c.Manifest.Portfolio.Builder, c)
		if err != nil {
			return c, err
		}
		if !ok {
			return c, fmt.Errorf("runner: unregistered portfolio builder %q%s", c.Manifest.Portfolio.Builder, scriptHookHint(c.Manifest.Portfolio.Builder, "js-"))
		}
		customBuilder = true
	}
	legacyBuilder := c.Manifest.Portfolio.EffectivePolicy() == "" || c.Manifest.Portfolio.Builder == "top-bottom-k-v1"
	if !customBuilder && legacyBuilder && (c.Manifest.Portfolio.K <= 0 || c.Manifest.Portfolio.LongNotional+c.Manifest.Portfolio.ShortNotional <= 0) {
		return c, errors.New("runner: top/bottom builder needs positive K and notional")
	}
	if c.PortfolioBuilder != nil && c.Manifest.Portfolio.Builder == "" {
		return c, errors.New("runner: custom portfolio builder needs versioned manifest identity")
	}
	if c.PortfolioBuilder == nil && c.Manifest.Portfolio.Builder == "" && c.Manifest.Portfolio.EffectivePolicy() == "" {
		c.Manifest.Portfolio.Builder = "top-bottom-k-v1"
	}
	if !customBuilder && c.Manifest.Portfolio.Mode != factor.Full && c.Manifest.Portfolio.Mode != factor.Patch {
		return c, errors.New("runner: invalid portfolio mode")
	}
	if c.Manifest.Portfolio.LongNotional < 0 || c.Manifest.Portfolio.ShortNotional < 0 || math.IsNaN(c.Manifest.Portfolio.LongNotional+c.Manifest.Portfolio.ShortNotional) || math.IsInf(c.Manifest.Portfolio.LongNotional+c.Manifest.Portfolio.ShortNotional, 0) {
		return c, errors.New("runner: invalid portfolio notional fractions")
	}
	return c, nil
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
