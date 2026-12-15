package tool

import (
	"slices"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/orm/storage"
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
	SchemaVersion int      `json:"schema_version"`
	OK            bool     `json:"ok"`
	Engines       []string `json:"engines"`
	StrategyCount int      `json:"strategy_count"`
	// Execution is the effective execution declaration per traded account, `--for live` of a time-series run only.
	Execution []entry.LiveExecution `json:"execution,omitempty"`
	// Storage is the backend the database section resolves to, `--for live` and `--for backtest` only: db_type or
	// port, whether it is a local QuestDB that is installed or running, and whether a start would need an install.
	Storage  *storage.BackendReport `json:"storage,omitempty"`
	Problems []config.Issue         `json:"problems"`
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
	// ValidateForLive applies the configuration rules and the static pre-flight of `trade` (entry.InspectLiveRunSpec):
	// run plan, strategies, production credential fields, API access and notification channels. No time range is
	// required and nothing touches the network, a database or a venue; what needs the network is `tool check-account`.
	ValidateForLive = "live"
)

// ValidateConfigFor is ValidateConfig for an explicit purpose (ValidateForBacktest, ValidateForConfig or
// ValidateForLive).
func ValidateConfigFor(load *config.LoadOptions, purpose string, skipStrategyNames bool) *ValidateConfigResult {
	staticOnly := purpose == ValidateForConfig
	if staticOnly {
		opts := *load
		opts.TimeRangeOptional = true
		load = &opts
	} else if purpose == ValidateForLive {
		opts := entry.LiveLoadOptions(*load) // the load `trade` and `hub` do at startup
		load = &opts
	}
	res := &ValidateConfigResult{SchemaVersion: ValidateConfigSchemaVersion, Engines: []string{}, Problems: []config.Issue{}}
	// the lists are always arrays: an engine list taken from the spec or the live pre-flight may be nil
	defer func() {
		if res.Engines == nil {
			res.Engines = []string{}
		}
		if res.Problems == nil {
			res.Problems = []config.Issue{}
		}
	}()
	spec, err := config.LoadSpec(load, false)
	if err != nil {
		res.Problems = loadProblems(err)
		return res
	}
	if purpose != ValidateForConfig {
		defer attachStorage(res, spec)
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
	if purpose == ValidateForLive {
		live := entry.InspectLiveRunSpec(spec, entry.InspectOptions{SkipStrategyNames: skipStrategyNames})
		res.OK = !live.Failed()
		res.Engines, res.StrategyCount, res.Execution = live.Engines, live.Strategies, live.Execution
		for _, problem := range live.Problems {
			problem.Message = config.Scrub(problem.Message, spec.SecretValues())
			res.Problems = append(res.Problems, problem)
		}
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

// attachStorage adds the static storage report and its warnings: an unset db_type, and a local QuestDB that is
// neither running nor installed (a start then fails with storage_backend_missing; banbot installs nothing itself).
func attachStorage(res *ValidateConfigResult, spec *config.Spec) {
	report := storage.InspectBackend(spec.View().Database, spec.DataDir())
	if report == nil {
		return
	}
	res.Storage = report
	for _, p := range report.Problems {
		res.Problems = append(res.Problems, config.Issue{Code: p.Code, Field: p.Field, Message: p.Message, Severity: config.SeverityWarning})
	}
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
	cmd := &cobra.Command{Use: "validate-config", Short: "statically validate a backtest, live or stored configuration", Args: cobra.NoArgs}
	var load config.LoadOptions
	var source cmdkit.ConfigSourceFlags
	var skipNames bool
	purpose := ValidateForBacktest
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&load.ConfigData, "config-data", "", "inline YAML config")
	cmd.Flags().BoolVar(&load.UserLevel, "user-level", false, "treat the --config files and --config-data as user-level: warn (secret_in_user_config) about literal credentials in them")
	cmd.Flags().BoolVar(&skipNames, "skip-strategy-names", false, "do not require the strategies to be compiled into this binary")
	cmd.Flags().StringVar(&purpose, "for", ValidateForBacktest, "what the configuration is validated for: backtest (a time range is required, the backtest preflight runs), live (the static pre-flight of trade: no time range, no network, no database) or config (configuration rules only: no time range, no preflight)")
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		if !slices.Contains([]string{ValidateForBacktest, ValidateForConfig, ValidateForLive}, purpose) {
			return nil, cmdkit.Fail("invalid_arguments", "--for must be backtest, live or config.")
		}
		load.DataDir, load.Configs, load.NoDefault = source.DataDir, config.ArrString(source.Configs), source.NoDefault
		load.Env = source.Env()
		res := ValidateConfigFor(&load, purpose, skipNames)
		if !res.OK {
			return res, cmdkit.QueryExit{Code: 2}
		}
		return res, nil
	})
	return cmd
}
