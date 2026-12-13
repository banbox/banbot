package config

import (
	"fmt"

	"github.com/banbox/banbot/core"
)

// RunPlanRule names a legality rule of a run plan. The CLI entries and the Web
// preflight evaluate the same rules, so a refusal never depends on the door a
// run came through.
type RunPlanRule string

const (
	// RuleLiveEnv: only prod and dry_run can trade through the execution path.
	RuleLiveEnv RunPlanRule = "live_env"
	// RuleHubFunding: a dry_run Hub account settles funding explicitly as zero.
	RuleHubFunding RunPlanRule = "hub_funding_policy"
	// RuleEmbeddedForbidden: dry_run never drives an embedded live adapter.
	RuleEmbeddedForbidden RunPlanRule = "embedded_forbidden"
	// RuleStrategyRegistered: every time-series policy names a registered strategy.
	RuleStrategyRegistered RunPlanRule = "strategy_registered"
)

// RunPlanError is the typed refusal of a run-plan rule.
type RunPlanError struct {
	Rule RunPlanRule
	Msg  string
}

func (e *RunPlanError) Error() string { return e.Msg }

func planError(rule RunPlanRule, format string, args ...any) error {
	return &RunPlanError{Rule: rule, Msg: fmt.Sprintf(format, args...)}
}

// UnsupportedLiveEnvMessage is the refusal text of a live environment the
// execution path does not serve.
func UnsupportedLiveEnvMessage(env string) string {
	if env == core.RunEnvTest {
		return "testnet live trading is not supported by the execution path; use env: dry_run or prod"
	}
	return fmt.Sprintf("live trading env %q is not supported by the execution path; use env: dry_run or prod", env)
}

// ValidateLiveEnv accepts the unset env (normalized to dry_run later), prod and dry_run.
func ValidateLiveEnv(env string) error {
	if env != "" && env != core.RunEnvProd && env != core.RunEnvDryRun {
		return planError(RuleLiveEnv, "%s", UnsupportedLiveEnvMessage(env))
	}
	return nil
}

// ValidateLiveTopology refuses an embedded live adapter in a dry_run: dry_run
// executes through the Hub paper account only.
func ValidateLiveTopology(env string, hub bool) error {
	if !hub && env == core.RunEnvDryRun {
		return planError(RuleEmbeddedForbidden, "factor: dry_run requires Hub paper execution; embedded live adapters are forbidden")
	}
	return nil
}

// LiveRunFacts is what a live run plan derives from its resolved account
// configurations: whether the robot trades through the Hub and the funding
// policy each account declares.
type LiveRunFacts struct {
	Hub             bool
	FundingPolicies []string
}

// Paper (dry_run) funding policies of a time-series account that holds perpetuals. FundingExplicitZero charges no
// funding, as the user's explicit choice. FundingVenueRate settles the venue's published funding rate on the
// paper account (the Hub's paper funding feed); a venue without a funding-rate feed falls back to zero with a
// logged warning.
const (
	FundingExplicitZero = "explicit-zero"
	FundingVenueRate    = "venue-rate"
)

// ValidateLiveRunPlan evaluates the legality rules of a live run that need no
// resource: the env, the dry_run funding and adapter restrictions and the
// registration of every time-series strategy. registered reports whether a
// strategy name resolves; nil skips the registration rule.
func (c *Config) ValidateLiveRunPlan(facts LiveRunFacts, registered func(name string) bool) error {
	if c == nil {
		return planError(RuleLiveEnv, "run plan requires a configuration")
	}
	env := c.Env
	if err := ValidateLiveEnv(env); err != nil {
		return err
	}
	if facts.Hub && env == core.RunEnvDryRun {
		for _, policy := range facts.FundingPolicies {
			if policy != FundingExplicitZero {
				return planError(RuleHubFunding, "factor: dry_run Hub requires funding_policy: explicit-zero (the venue-rate paper funding feed serves time-series accounts only)")
			}
		}
	}
	if err := ValidateLiveTopology(env, facts.Hub); err != nil {
		return err
	}
	for _, policy := range c.TimeSeriesPolicies() {
		if _, err := c.PolicyAccounts(policy); err != nil {
			return err
		}
		if registered != nil && !registered(policy.Name) {
			return planError(RuleStrategyRegistered, "mixed live: TS strategy %s is not registered", policy.Name)
		}
	}
	return nil
}

// UnregisteredTimeSeries lists the time-series policy names for which
// registered reports false, in policy order. It is the shared strategy check of
// the Web preflight and the backtest entries.
func (c *Config) UnregisteredTimeSeries(registered func(name string) bool) []string {
	var missing []string
	for _, policy := range c.TimeSeriesPolicies() {
		if !registered(policy.Name) {
			missing = append(missing, policy.Name)
		}
	}
	return missing
}
