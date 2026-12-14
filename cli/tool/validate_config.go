package tool

import (
	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
)

// ValidateConfigSchemaVersion is the schema_version of the `tool validate-config --json` result.
const ValidateConfigSchemaVersion = 1

// Fallback codes of problems whose rule has no stable code of its own.
const (
	codeInvalidConfig   = "invalid_config"
	codePreflightFailed = "preflight_failed"
)

// ValidateConfigResult is the `data` of `tool validate-config --json`. Problems are redacted: they name a rule
// and a configuration field, never a credential or connection string.
type ValidateConfigResult struct {
	SchemaVersion int            `json:"schema_version"`
	OK            bool           `json:"ok"`
	Engines       []string       `json:"engines"`
	StrategyCount int            `json:"strategy_count"`
	Problems      []config.Issue `json:"problems"`
}

// ValidateConfig statically validates one configuration the way a backtest submission does and returns every
// problem found. It never fails: a bad configuration is a result with OK false.
func ValidateConfig(load *config.LoadOptions, skipStrategyNames bool) *ValidateConfigResult {
	return ValidateConfigFor(load, ValidateForBacktest, skipStrategyNames)
}

// What a configuration is validated for.
const (
	// ValidateForBacktest applies the rules of a backtest submission: a time range is required for time-series
	// policies and the backtest preflight runs.
	ValidateForBacktest = "backtest"
	// ValidateForConfig applies the configuration rules only (keys, types, markets, policies, budgets): no time
	// range is required and no backtest preflight runs. For a configuration that is deployed or stored, not
	// back-tested.
	ValidateForConfig = "config"
)

// ValidateConfigFor is ValidateConfig for an explicit purpose (ValidateForBacktest or ValidateForConfig).
func ValidateConfigFor(load *config.LoadOptions, purpose string, skipStrategyNames bool) *ValidateConfigResult {
	staticOnly := purpose == ValidateForConfig
	if staticOnly {
		opts := *load
		opts.TimeRangeOptional = true
		load = &opts
	}
	res := &ValidateConfigResult{SchemaVersion: ValidateConfigSchemaVersion, Engines: []string{}, Problems: []config.Issue{}}
	spec, err := config.LoadSpec(load, false)
	if err != nil {
		res.Problems = loadProblems(err)
		return res
	}
	// Layer findings (secret_in_user_config) are warnings: they ride along with whatever else is found.
	defer func() { res.Problems = append(res.Problems, spec.LayerIssues()...) }()
	// The configuration rules run first, on a copy: they need no strategy and report every field they reject.
	// An archive-only factor run declares no markets, so the market rules apply when markets or a time-series
	// policy are present.
	if usesMarkets(spec.View()) {
		if normErr := spec.View().Clone().NormalizeRuntime(); normErr != nil {
			res.Problems = config.IssueOf(normErr, codeInvalidConfig, spec.SecretValues())
			return res
		}
	}
	if staticOnly {
		res.OK = true
		res.Engines = spec.Engines()
		res.StrategyCount = len(spec.View().Policies)
		return res
	}
	report, inspectErr := entry.InspectBacktestRunSpecWith(spec, entry.InspectOptions{SkipStrategyNames: skipStrategyNames})
	if inspectErr != nil {
		res.Problems = config.IssueOf(inspectErr, codePreflightFailed, spec.SecretValues())
		return res
	}
	res.OK = true
	res.Engines = report.Engines
	res.StrategyCount = len(report.Strategies)
	for _, warning := range report.Warnings {
		res.Problems = append(res.Problems, config.Issue{Code: warning.Code, Message: warning.Message, Severity: config.SeverityWarning})
	}
	return res
}

func usesMarkets(cfg *config.Config) bool {
	if len(cfg.Markets) > 0 {
		return true
	}
	for _, policy := range cfg.Policies {
		if policy != nil && policy.IsEngine(config.EngineTimeSeries) {
			return true
		}
	}
	return false
}

// loadProblems types a load failure. Parser errors can quote input values such as the DSN, so an untyped one
// is reduced to a fixed message.
func loadProblems(err error) []config.Issue {
	if issues := config.IssuesOf(err); len(issues) > 0 {
		return issues
	}
	return []config.Issue{{Code: codeInvalidConfig, Message: "Could not load configuration. Check the config sources and values.", Severity: config.SeverityError}}
}

func NewValidateConfig() *cobra.Command {
	cmd := &cobra.Command{Use: "validate-config", Short: "statically validate a backtest configuration", Args: cobra.NoArgs}
	var load config.LoadOptions
	var source cmdkit.ConfigSourceFlags
	var skipNames, noEnv bool
	purpose := ValidateForBacktest
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&load.ConfigData, "config-data", "", "inline YAML config")
	cmd.Flags().BoolVar(&load.UserLevel, "user-level", false, "treat the --config files and --config-data as user-level: warn (secret_in_user_config) about literal credentials in them")
	cmd.Flags().BoolVar(&skipNames, "skip-strategy-names", false, "do not require the strategies to be compiled into this binary")
	cmd.Flags().BoolVar(&noEnv, "no-env-expand", false, "reject ${VAR} references (env_expand_disabled) instead of reading them from the process environment; for configuration text that did not come from this machine's operator")
	cmd.Flags().StringVar(&purpose, "for", ValidateForBacktest, "what the configuration is validated for: backtest (a time range is required, the backtest preflight runs) or config (configuration rules only: no time range, no preflight)")
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		if purpose != ValidateForBacktest && purpose != ValidateForConfig {
			return nil, cmdkit.Fail("invalid_arguments", "--for must be backtest or config.")
		}
		load.DataDir, load.Configs, load.NoDefault = source.DataDir, config.ArrString(source.Configs), source.NoDefault
		load.Env = config.EnvExpandAll()
		if noEnv {
			load.Env = config.EnvDisabled()
		}
		res := ValidateConfigFor(&load, purpose, skipNames)
		if !res.OK {
			return res, cmdkit.QueryExit{Code: 2}
		}
		return res, nil
	})
	return cmd
}
