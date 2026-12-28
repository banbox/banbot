package config

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	// RealRuleMaxValidity is the longest a real-account approval rule may stay valid from the moment it is loaded.
	RealRuleMaxValidity = 30 * 24 * time.Hour
	// DefaultRealSlippageBuffer is added to estimated notionals on real accounts when slippage_buffer is unset.
	DefaultRealSlippageBuffer = 0.005
	// DefaultRealMaxFailures is the consecutive dispatch failures that trip the kill switch on real accounts.
	DefaultRealMaxFailures = 3
)

// Approval requests filed with a paired API key come from the key, not from the person who created it: their
// applicant is PairedPrincipalPrefix plus the key id, and a rule names one key that way or every key with
// PairedKeysPrincipal. A login user is never such a principal.
const (
	PairedPrincipalPrefix = "agent:"
	PairedKeysPrincipal   = PairedPrincipalPrefix + "*"
)

// PairedPrincipal is the applicant of the requests filed with the key keyID.
func PairedPrincipal(keyID string) string { return PairedPrincipalPrefix + keyID }

var pairedRulePrincipal = regexp.MustCompile(`^agent:(\*|tk_[0-9a-f]{8})$`)

// The script action classes: they let a paired API key ask for a script pre-authorization rule, or for a
// script change that needs confirmation.
const (
	ActionScriptPreAuth = "script_preauth"
	ActionScriptChange  = "script_change"
)

// looksPaired reports a name in the namespace of paired keys, typos of it included: another case, spaces around
// it or a full-width colon would otherwise match nothing without a word.
func looksPaired(name string) bool {
	name = strings.ToLower(strings.TrimSpace(strings.ReplaceAll(name, "\uff1a", ":")))
	return strings.HasPrefix(strings.Replace(name, " :", ":", 1), PairedPrincipalPrefix)
}

// ApprovalActions lists every action an approval rule may allow.
var ApprovalActions = []string{"pause_entries", "resume_entries", "close_order", "close_all_orders",
	"force_enter", "set_job_params", "enable_job", "disable_job", ActionScriptPreAuth, ActionScriptChange}

// ApprovalReducingActions are the actions a reduce_only rule may allow.
var ApprovalReducingActions = []string{"pause_entries", "close_order", "close_all_orders", "disable_job"}

// Window parses valid_from/valid_until. Empty values return zero times.
func (r LiveMCPApprovalRule) Window() (from, until time.Time, err error) {
	if s := strings.TrimSpace(r.ValidFrom); s != "" {
		if from, err = time.Parse(time.RFC3339, s); err != nil {
			return from, until, fmt.Errorf("valid_from must be RFC3339: %w", err)
		}
	}
	if s := strings.TrimSpace(r.ValidUntil); s != "" {
		if until, err = time.Parse(time.RFC3339, s); err != nil {
			return from, until, fmt.Errorf("valid_until must be RFC3339: %w", err)
		}
	}
	if !from.IsZero() && !until.IsZero() && !until.After(from) {
		return from, until, fmt.Errorf("valid_until must be after valid_from")
	}
	return from, until, nil
}

// ActiveAt reports whether now lies inside the rule's validity window.
func (r LiveMCPApprovalRule) ActiveAt(now time.Time) bool {
	from, until, err := r.Window()
	if err != nil {
		return false
	}
	return (from.IsZero() || !now.Before(from)) && (until.IsZero() || now.Before(until))
}

func positiveMap(m map[string]float64) bool {
	if len(m) == 0 {
		return false
	}
	for _, v := range m {
		if !(v > 0) || math.IsInf(v, 0) {
			return false
		}
	}
	return true
}

// ValidateStatic checks shape and ranges that are wrong on any account.
func (r LiveMCPApprovalRule) ValidateStatic() error {
	if _, _, err := r.Window(); err != nil {
		return err
	}
	if r.Principal != strings.TrimSpace(r.Principal) {
		return fmt.Errorf("principal %q must not start or end with spaces", r.Principal)
	}
	if looksPaired(r.Principal) && !pairedRulePrincipal.MatchString(r.Principal) {
		return fmt.Errorf("principal %q must be %q or %q followed by a key id", r.Principal, PairedKeysPrincipal, PairedPrincipalPrefix)
	}
	if r.DailyMaxCalls < 0 {
		return fmt.Errorf("daily_max_calls must not be negative")
	}
	for currency, v := range r.DailyMaxNotional {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("daily_max_notional[%s] must be a non-negative number", currency)
		}
	}
	for name, p := range r.AllowParams {
		if math.IsNaN(p.Min) || math.IsNaN(p.Max) || p.Min > p.Max {
			return fmt.Errorf("allow_params[%s] needs min <= max", name)
		}
	}
	for _, action := range r.Actions {
		if r.ReduceOnly && !slices.Contains(ApprovalReducingActions, action) {
			return fmt.Errorf("reduce_only rule cannot allow %q", action)
		}
	}
	return nil
}

// ValidateReal lists what a rule must carry before it may touch a real account:
// per-order and cumulative caps, daily caps and an expiry at most 30 days ahead.
func (r LiveMCPApprovalRule) ValidateReal(now time.Time) error {
	if err := r.ValidateStatic(); err != nil {
		return err
	}
	if r.Principal == "" || r.Account == "" || len(r.Actions) == 0 {
		return fmt.Errorf("principal, account and actions are required")
	}
	for _, action := range r.Actions {
		if !slices.Contains(ApprovalActions, action) {
			return fmt.Errorf("unknown action %q", action)
		}
	}
	if len(r.Pairs) == 0 || len(r.Strategies) == 0 {
		return fmt.Errorf("pairs and strategies whitelists are required")
	}
	if !positiveMap(r.MaxOrder) {
		return fmt.Errorf("max_order (per-order notional) must be set and positive")
	}
	if !positiveMap(r.MaxCumulative) {
		return fmt.Errorf("max_cumulative must be set and positive")
	}
	if !positiveMap(r.DailyMaxNotional) {
		return fmt.Errorf("daily_max_notional must be set and positive")
	}
	if r.DailyMaxCalls <= 0 {
		return fmt.Errorf("daily_max_calls must be positive")
	}
	if r.MaxCalls <= 0 || r.MaxCalls > 600 || r.MaxInFlight <= 0 || r.MaxInFlight > 8 {
		return fmt.Errorf("max_calls must be in 1..600 and max_in_flight in 1..8")
	}
	_, until, _ := r.Window()
	if until.IsZero() {
		return fmt.Errorf("valid_until is required")
	}
	if !until.After(now) {
		return fmt.Errorf("valid_until is already in the past")
	}
	if until.After(now.Add(RealRuleMaxValidity)) {
		return fmt.Errorf("valid_until must be within 30 days")
	}
	return nil
}

// ValidateStatic checks every rule and the numeric knobs of the approval policy.
func (c LiveMCPApprovalConfig) ValidateStatic() error {
	if c.SlippageBuffer < 0 || c.SlippageBuffer > 0.1 || math.IsNaN(c.SlippageBuffer) {
		return fmt.Errorf("api_server.mcp.approvals.slippage_buffer must be within [0, 0.1]")
	}
	if c.MaxConsecutiveFailures < 0 {
		return fmt.Errorf("api_server.mcp.approvals.max_consecutive_failures must not be negative")
	}
	for i, rule := range c.Rules {
		if err := rule.ValidateStatic(); err != nil {
			return fmt.Errorf("api_server.mcp.approvals.rules[%d]: %w", i, err)
		}
	}
	return nil
}

// Slippage returns the buffer applied to estimated notionals.
func (c LiveMCPApprovalConfig) Slippage(real bool) float64 {
	if c.SlippageBuffer > 0 || !real {
		return c.SlippageBuffer
	}
	return DefaultRealSlippageBuffer
}

// FailureTripLimit returns how many consecutive failed dispatches trip the kill switch (0 disables).
func (c LiveMCPApprovalConfig) FailureTripLimit(real bool) int {
	if c.MaxConsecutiveFailures > 0 || !real {
		return c.MaxConsecutiveFailures
	}
	return DefaultRealMaxFailures
}

// RealAccountProblems lists every unmet prerequisite for operating a real account through approvals.
// An empty result means the switch may take effect. tradable is the number of accounts without no_trade that
// the approval service's runtime trades: one per account runtime, so a process with several accounts passes 1 for
// each of them and every account decides for itself.
func (c *APIServerConfig) RealAccountProblems(tradable int) []string {
	if c == nil {
		return []string{"api_server is not configured"}
	}
	var problems []string
	if !c.MCP.AllowRealAccount {
		problems = append(problems, "api_server.mcp.allow_real_account is false (default)")
	}
	if !c.MCP.Enable {
		problems = append(problems, "api_server.mcp.enable must be true")
	}
	if !c.MCP.Approvals.Enable {
		problems = append(problems, "api_server.mcp.approvals.enable must be true")
	}
	if tradable != 1 {
		problems = append(problems, fmt.Sprintf("exactly one tradable account per approval runtime is required, found %d", tradable))
	}
	return problems
}
