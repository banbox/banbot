package config

import (
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// NormalizeRuntime finalizes a Config for a Runtime: it fills the declared defaults, checks the declared
// enums and ranges, validates and completes `markets`, `venues`, `accounts` and the time-series policies, and
// prepares those policies. It is idempotent and never opens a service.
func (c *Config) NormalizeRuntime() *errs.Error { return c.normalizeRuntime(nil) }

// normalizeRuntime is NormalizeRuntime that reports the yaml path of every default it applies.
func (c *Config) normalizeRuntime(record func(path string)) (err *errs.Error) {
	defer func() { err = c.scrubErr(err) }()
	if err := validateTimeSeriesPolicies(c.TimeSeriesPolicies()); err != nil {
		return err
	}
	if err := applyDefaults(c, true, record); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if err := validateSchema(c); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if err := c.NormalizeMarkets(); err != nil {
		return err
	}
	if err := c.normalizeMarginModes(); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if err := c.normalizePositionModes(); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	c.StratPerf.Validate()
	c.SpiderAddr = strings.ReplaceAll(c.SpiderAddr, "host.docker.internal", "127.0.0.1")
	return c.NormalizeRunPolicies()
}

// NormalizeRunPolicies prepares policy fields for an explicit runtime without
// installing configuration into package-level state.
func (c *Config) NormalizeRunPolicies() (err *errs.Error) {
	defer func() { err = c.scrubErr(err) }()
	if err := validateTimeSeriesPolicies(c.TimeSeriesPolicies()); err != nil {
		return err
	}
	counts := make(map[string]int)
	for _, policy := range c.TimeSeriesPolicies() {
		policy.Engine = EngineTimeSeries
		policy.Index = counts[policy.Name]
		counts[policy.Name]++
		if policy.TimeFrames != "" && len(policy.RunTimeframes) == 0 {
			policy.RunTimeframes = SplitTimeFrames(policy.TimeFrames)
		}
		policy.Roll = strings.ToLower(strings.TrimSpace(policy.Roll))
		if policy.Roll != "" && !slices.Contains(RollPolicies, policy.Roll) {
			return errs.New(core.ErrBadConfig, NewIssue(CodePolicyRollUnknown, "run_policy."+policy.Name+".roll", "run_policy %s: roll %q is unknown, expected one of: %s", policy.Name, policy.Roll, strings.Join(RollPolicies, ", ")))
		}
		if policy.Params == nil {
			policy.Params = make(map[string]float64)
		}
		policy.defs = make(map[string]*core.Param)
	}
	return nil
}
