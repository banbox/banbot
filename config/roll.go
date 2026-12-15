package config

import (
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

// What a live or dry-run roll does when the close of the old leg is still not done after the retry bound
// (RollConfig.OnCloseFail). The back-test always closes at the old contract's last known price instead.
const (
	// OnCloseFailHold keeps the position on the old contract, reports roll_close_failed (event and alert) and stops
	// rolling that lot automatically; the expiry guard stays the last safety net (default).
	OnCloseFailHold = "hold"
	// OnCloseFailRetryNextSession keeps the lot rolling: after the bound the lot is reported once and tried again,
	// with a fresh bound, from the first bar of the next trading day.
	OnCloseFailRetryNextSession = "retry_next_session"
)

// OnCloseFails are the accepted values of RollConfig.OnCloseFail.
var OnCloseFails = []string{OnCloseFailHold, OnCloseFailRetryNextSession}

// RollConfig is `markets.<label>.roll`.
type RollConfig struct {
	// Rule: lead (default), calendar or venue, see orm.RollRule.
	Rule string `yaml:"rule,omitempty" mapstructure:"rule" schema:"enum=lead|calendar|venue hint" doc:"How the roll table is derived: lead (default) trades the contract that leads in volume and open interest, calendar the rank-th nearest unexpired contract, venue the main contract the venue names; empty = lead." doc_zh:"换月表推导规则：lead（默认）交易成交量与持仓量领先的合约，calendar 交易第 rank 近的未到期合约，venue 使用场所给出的主力合约；为空即 lead"`
	// Rank: 1 = dominant / front contract (default), 2 = second dominant / second nearest, ...
	Rank int `yaml:"rank,omitempty" mapstructure:"rank" schema:"min=0" doc:"Which contract to follow: 1 = dominant / front contract, 2 = second dominant / second nearest expiry, and so on (0 = 1)." doc_zh:"跟踪第几个合约：1 为主力/最近月合约，2 为次主力/次近月，依此类推（0 即 1）"`
	// LeadDays: trading days another contract must lead in both volume and open interest before the switch
	// (default 1).
	LeadDays int `yaml:"lead_days,omitempty" mapstructure:"lead_days" schema:"min=0" doc:"Lead rule: trading days another contract must lead in both volume and open interest before the roll switches to it (0 = 1)." doc_zh:"lead 规则：其他合约的成交量和持仓量都需连续领先多少个交易日才换月（0 即 1）"`
	// ExpiryDays > 0 also rolls N trading days before the held contract's expiry.
	ExpiryDays int `yaml:"expiry_days,omitempty" mapstructure:"expiry_days" schema:"min=0" doc:"0 = off. N > 0 also rolls to a later contract once the held contract is within N trading days of its expiry." doc_zh:"0 为关闭；N > 0 时，持有合约距到期不足 N 个交易日也换到更晚到期的合约"`
	// GuardDays is the expiry safety net: a position still open in a contract GuardDays trading days before its
	// expiry or later is closed (never left to physical delivery). 0 = DefaultGuardDays, negative = off.
	GuardDays int `yaml:"guard_days,omitempty" mapstructure:"guard_days" doc:"Expiry safety net in trading days: a position still open in a contract this many trading days before its expiry or later is closed instead of going to delivery (0 = the default, negative = off)." doc_zh:"到期保护的交易日数：持仓合约距到期不足该交易日数（含到期后）仍未平仓时强制平仓，避免进入交割（0 即默认值，负数为关闭）"`
	// CloseRetryBars: the close of the old contract at a roll is attempted on the roll bar and, while the old
	// contract cannot take it (locked against the closing side at a price limit, suspended, outside a tradable
	// session, or refused by the venue for a reason that can pass), on each following bar of the series' timeframe,
	// at most CloseRetryBars bars after the roll bar. Back-test: the attempt is matched on the old contract's raw
	// bar; when the bound is exhausted the position is closed at the old contract's last known price (WARN log,
	// EvtOrderRejected roll_close_deferred). Live and dry-run: the attempt is sent to the venue unless the known
	// price limits, status and session already say it cannot fill; when the bound is exhausted OnCloseFail decides.
	// 0 = DefaultCloseRetryBars (5), negative = no retry (the first failed attempt is the last).
	CloseRetryBars int `yaml:"close_retry_bars,omitempty" mapstructure:"close_retry_bars" doc:"How many bars after the roll bar the close of the old contract is retried (0 = 5, negative = no retry)." doc_zh:"换月时旧合约平仓失败后，在换月 bar 之后最多再重试多少根 bar（0 即 5，负数不重试）"`
	// OnCloseFail (live and dry-run only): OnCloseFailHold (default) or OnCloseFailRetryNextSession.
	OnCloseFail string `yaml:"on_close_fail,omitempty" mapstructure:"on_close_fail" doc:"Behavior when closing fails." doc_zh:"平仓失败时的处理"`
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
		return invalidf("%s.rule: unknown roll rule %q, expected one of: %s", path, r.Rule, strings.Join(RollKinds, ", "))
	}
	r.OnCloseFail = strings.ToLower(strings.TrimSpace(r.OnCloseFail))
	if r.OnCloseFail != "" && !slices.Contains(OnCloseFails, r.OnCloseFail) {
		return invalidf("%s.on_close_fail: unknown value %q, expected one of: %s", path, r.OnCloseFail, strings.Join(OnCloseFails, ", "))
	}
	if r.Rank < 0 || r.LeadDays < 0 || r.ExpiryDays < 0 {
		return invalidf("%s: rank, lead_days and expiry_days cannot be negative", path)
	}
	return nil
}

// CloseFail returns the effective terminal behaviour of a live roll close that ran out of retries.
func (r *RollConfig) CloseFail() string {
	if r == nil || r.OnCloseFail == "" {
		return OnCloseFailHold
	}
	return r.OnCloseFail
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
