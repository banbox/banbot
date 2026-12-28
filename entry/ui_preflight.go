package entry

import (
	"errors"
	"fmt"
	"github.com/banbox/banbot/internal/defs"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banexg/errs"
)

// InspectBacktestRunSpec shares the ordinary defaults and definition compiler,
// but leaves archive inspection, storage and execution readiness to submission.
func InspectBacktestRunSpec(spec *config.Spec) (*dev.BacktestInspection, error) {
	return InspectBacktestRunSpecWith(spec, InspectOptions{})
}

// badConfigIssue is a core.ErrBadConfig error carrying one typed config.Issue.
func badConfigIssue(issue *config.Issue) error { return errs.New(core.ErrBadConfig, issue) }

// ExecSchemaVersion is the execution store schema version this build reads and writes.
const ExecSchemaVersion = store.ExecSchemaVersion

// CodeStrategyNotFound is the Issue code of a time-series policy whose strategy is not registered.
const CodeStrategyNotFound = "strategy_not_found"

// CodeDefinitionNotFound is the Issue code of a factor policy whose Go definition is not registered.
const CodeDefinitionNotFound = "definition_not_found"

// InspectOptions tunes InspectBacktestRunSpecWith.
type InspectOptions struct {
	// SkipStrategyNames leaves out every check that needs compiled strategies: registered time-series strategy
	// names and the Go builder of a factor definition. The pure configuration rules still run.
	SkipStrategyNames bool
	// KnownStrategy, when set, accepts time-series strategy names beyond the registered ones (a newer build).
	KnownStrategy func(string) bool
}

// InspectBacktestRunSpecWith is InspectBacktestRunSpec with options.
func InspectBacktestRunSpecWith(spec *config.Spec, opts InspectOptions) (*dev.BacktestInspection, error) {
	if spec == nil {
		return nil, errors.New("backtest RunSpec is required")
	}
	u := spec.View()
	if len(u.Policies) == 0 {
		return nil, badConfigIssue(config.NewIssue("run_policy_required", "run_policy", "run_policy is required"))
	}
	report := &dev.BacktestInspection{Version: 1, Engines: spec.Engines(), Strategies: []dev.StrategyInspection{}, Warnings: []dev.PreflightIssue{{Code: "data_not_checked", Message: "Static validation does not check data coverage, archive identity, market metadata or live readiness."}}}
	var configs []runner.Config
	var resolved []map[string]resolvedFactorValue
	factorUnchecked := false
	if slices.Contains(report.Engines, config.EngineFactor) {
		mode, err := factorBacktestMode(spec)
		if err != nil {
			return nil, err
		}
		report.ExecutionMode = string(mode)
		configs, err = buildFactorConfigsWithArchiveInspection(spec, mode, false)
		if err != nil && opts.SkipStrategyNames && errors.Is(err, defs.ErrUnregisteredDefinition) {
			// The Go builder of the definition is not compiled in: the factor rules behind it cannot run.
			factorUnchecked, configs, err = true, nil, nil
			report.Warnings = append(report.Warnings, dev.PreflightIssue{Code: "factor_definition_not_checked", Message: "A factor definition is not registered in this binary; the factor rules behind it were not checked."})
		}
		if err != nil {
			if errors.Is(err, defs.ErrUnregisteredDefinition) {
				err = badConfigIssue(config.NewIssue(CodeDefinitionNotFound, "run_policy.factor.definition", "%s (build and run the strategy project that registers it)", err.Error()))
			}
			return nil, err
		}
		for _, c := range configs {
			if err := runner.ValidateStaticConfig(c); err != nil {
				return nil, err
			}
			if len(c.Chunks) > 0 {
				report.Warnings = append(report.Warnings, dev.PreflightIssue{Code: "archive_not_checked", Message: "Archive contents, inferred prices and execution units will be checked when submitting the backtest."})
			}
		}
		if err := validateAccountHistoryPaths(spec, configs); err != nil {
			return nil, err
		}
		if !factorUnchecked {
			resolved, err = resolvedFactorValues(spec, configs)
			if err != nil {
				return nil, err
			}
		}
	} else if err := validateNoColdHistory(spec); err != nil {
		return nil, err
	}
	if err := validateAdviceRecording(spec); err != nil {
		return nil, err
	}
	if !opts.SkipStrategyNames {
		if err := validateBacktestStrategyNames(spec, opts.KnownStrategy); err != nil {
			return nil, err
		}
	}
	position := 0
	for _, policy := range u.Policies {
		item := dev.StrategyInspection{Engine: policy.Engine, Name: policy.Name, ID: policy.StrategyID, Account: policy.Account}
		if policy.Engine == config.EngineFactor && factorUnchecked {
			item.TimeFrame = fmt.Sprint(u.RunTimeframes)
			if item.ID == "" {
				item.ID = policy.Name
			}
		} else if policy.Engine == config.EngineFactor {
			c := configs[position]
			item.ID, item.Account = c.StrategyID, c.AccountID
			item.TimeFrame = c.Factor.TimeFrame
			item.Resolved = resolved[position]
			// Unknown archive-derived evidence must not be presented as a default.
			for _, key := range []string{"price_source", "price_timeframe", "price_field", "visibility_policy", "funding_policy"} {
				if value := resolved[position][key]; value.Value == "" {
					delete(resolved[position], key)
				}
			}
			position++
		} else {
			// More fields named id/account stay custom parameters.
			frames := policy.RunTimeframes
			if len(frames) == 0 {
				frames = u.RunTimeframes
			}
			item.TimeFrame = fmt.Sprint(frames)
			if item.ID == "" {
				item.ID = policy.Name
			}
		}
		report.Strategies = append(report.Strategies, item)
	}
	raw, err := spec.EffectiveYAML(true)
	if err != nil {
		return nil, err
	}
	// the preflight document is shown to the page: also hide notification recipients and URLs with credentials
	report.EffectiveConfig = config.RedactConfigText(string(raw))
	return report, nil
}
