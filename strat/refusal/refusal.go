// Package refusal is the record of a strategy entry the engine refused, kept for a live dashboard. It is not
// part of the strategy SDK. Together with market/rule, the Hub sets of execution/account and the advice codes of
// strat, the codes below are every code a Refusal can carry.
package refusal

import (
	"strings"
	"unicode/utf8"
)

// UnknownOutcome is the engine's report of a sent order whose outcome is still unknown. It is not a refusal (the
// order may have filled) and is never recorded.
const UnknownOutcome = "venue_unknown_outcome"

// OCOExitTag is the exit tag of the entry cancelled because its OCO sibling filled: not a refusal either.
const OCOExitTag = "oco_cancel"

// Codes of refusals raised by the engine's entry gates and order manager rather than by a rule set or the
// account owner.
const (
	PairBanned           = "pair_banned"             // the pair is banned for a while
	NoOrderMode          = "no_order_mode"           // the run mode does not trade
	EntryDisabled        = "account_entry_disabled"  // entries are paused for the account
	MaxOpenOrders        = "max_open_orders"         // the account limit of open orders
	MaxSimulOpen         = "max_simul_open"          // the account limit of entries of one bar
	StrategyMaxOpen      = "strategy_max_open"       // the policy's max_open
	StrategyMaxSimulOpen = "strategy_max_simul_open" // the policy's max_simul_open
	OpenDisabled         = "open_disabled"           // opening this side is switched off
	SizeRejected         = "size_rejected"           // the size cannot be traded or exceeds the allowance
	LadderUnsupported    = "ladder_unsupported"      // the take-profit ladder cannot be expressed
	VenueMinimum         = "venue_minimum"           // below the venue minimum
	InvalidRequest       = "invalid_request"         // OpenOrder rejected the request with an error
	InstrumentNotTraded  = "instrument_not_traded"   // the account does not trade the instrument
	EntryFailed          = "entry_failed"            // the order manager failed before anything was sent
	NotProcessed         = "not_processed"           // queued behind a failed request and dropped
)

// Codes lists the codes above.
var Codes = []string{PairBanned, NoOrderMode, EntryDisabled, MaxOpenOrders, MaxSimulOpen, StrategyMaxOpen,
	StrategyMaxSimulOpen, OpenDisabled, SizeRejected, LadderUnsupported, VenueMinimum, InvalidRequest,
	InstrumentNotTraded, EntryFailed, NotProcessed}

// Refusal is one strategy entry the engine refused. It is a value: recording copies it and shares nothing with
// the trading goroutine.
type Refusal struct {
	TimeMS    int64
	Account   string
	Pair      string
	Strategy  string
	TimeFrame string
	Short     bool
	Tag       string
	Code      string
	// Msg is a short detail of the refusal. It can quote values of the request: untrusted text.
	Msg string
	// AdviceRecordID is the decision behind an advice refusal, from the gate's answer only.
	AdviceRecordID string
}

// Bounded is s cut to at most n bytes at a rune boundary. A cut string is copied, so a kept record does not hold
// the long original.
func Bounded(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return strings.Clone(s[:n])
}

// Recorder is an optional extension of strat.Host that keeps the refusals a dashboard can list. NoteRefusal
// never blocks and never panics.
type Recorder interface {
	RecordsRefusals() bool
	NoteRefusal(Refusal)
}
