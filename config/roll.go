package config

import (
	"fmt"
	"slices"
	"strings"
)

// Roll rules of a continuous futures instrument (orm.RollKind*), and the policies of a strategy at a roll.
const (
	RollKindLead     = "lead"     // switch to the contract that leads in volume and open interest (default)
	RollKindCalendar = "calendar" // the rank-th nearest unexpired contract
	RollKindVenue    = "venue"    // follow the venue's own dominant contract (polled)

	RollPolicyAuto      = "auto"       // close the old contract and open the same position in the new one
	RollPolicyManual    = "manual"     // only tell the strategy (EvtContractRoll); it moves its own positions
	RollPolicyCloseOnly = "close_only" // close the old contract, the strategy decides whether to re-enter
)

// RollKinds and RollPolicies are the accepted values.
var (
	RollKinds    = []string{RollKindLead, RollKindCalendar, RollKindVenue}
	RollPolicies = []string{RollPolicyAuto, RollPolicyManual, RollPolicyCloseOnly}
)

// DefaultGuardDays is the expiry safety net default: a position still open in a contract one trading day before
// its expiry is closed.
const DefaultGuardDays = 1

// DefaultCloseRetryBars is the default of RollConfig.CloseRetryBars.
const DefaultCloseRetryBars = 5

// RollConfig is `markets.<label>.roll`.
type RollConfig struct {
	// Rule: lead (default), calendar or venue, see orm.RollRule.
	Rule string `yaml:"rule,omitempty" mapstructure:"rule"`
	// Rank: 1 = dominant / front contract (default), 2 = second dominant / second nearest, ...
	Rank int `yaml:"rank,omitempty" mapstructure:"rank"`
	// LeadDays: trading days another contract must lead in both volume and open interest before the switch
	// (default 1).
	LeadDays int `yaml:"lead_days,omitempty" mapstructure:"lead_days"`
	// ExpiryDays > 0 also rolls N trading days before the held contract's expiry.
	ExpiryDays int `yaml:"expiry_days,omitempty" mapstructure:"expiry_days"`
	// GuardDays is the expiry safety net: a position still open in a contract GuardDays trading days before its
	// expiry or later is closed (never left to physical delivery). 0 = DefaultGuardDays, negative = off.
	GuardDays int `yaml:"guard_days,omitempty" mapstructure:"guard_days"`
	// CloseRetryBars (back-test): the close of the old contract at a roll is matched like any exit on the old
	// contract's raw bar at the roll bar (price limits, session and suspension apply). A close the old contract
	// cannot take (locked at a limit, suspended, closed) stays pending and is retried on the old contract's raw bar
	// of each following bar, at most CloseRetryBars bars after the roll bar; then the position is closed at the old
	// contract's last known price (WARN log, EvtOrderRejected to the strategy). 0 = DefaultCloseRetryBars (5),
	// negative = no retry (the first refusal falls back at once).
	CloseRetryBars int `yaml:"close_retry_bars,omitempty" mapstructure:"close_retry_bars"`
}

// CloseRetries returns the effective number of retry bars after the roll bar.
func (r *RollConfig) CloseRetries() int {
	if r == nil || r.CloseRetryBars == 0 {
		return DefaultCloseRetryBars
	}
	return max(r.CloseRetryBars, 0)
}

// Normalize validates and lower-cases the rule.
func (r *RollConfig) Normalize(path string) error {
	r.Rule = strings.ToLower(strings.TrimSpace(r.Rule))
	if r.Rule != "" && !slices.Contains(RollKinds, r.Rule) {
		return fmt.Errorf("%s.rule: unknown roll rule %q, expected one of: %s", path, r.Rule, strings.Join(RollKinds, ", "))
	}
	if r.Rank < 0 || r.LeadDays < 0 || r.ExpiryDays < 0 {
		return fmt.Errorf("%s: rank, lead_days and expiry_days cannot be negative", path)
	}
	return nil
}

// Guard returns the effective safety-net distance in trading days, 0 when it is off.
func (r *RollConfig) Guard() int {
	if r == nil || r.GuardDays == 0 {
		return DefaultGuardDays
	}
	return max(r.GuardDays, 0)
}

// RollPolicyOf returns the roll policy of a run policy (auto by default).
func RollPolicyOf(p *RunPolicyConfig) string {
	if p == nil || p.Roll == "" {
		return RollPolicyAuto
	}
	return p.Roll
}
