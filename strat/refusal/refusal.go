// Package refusal is the record of a strategy entry the engine refused, kept for a live dashboard. It is not
// part of the strategy SDK. Together with market/rule, the Hub sets of execution/account and the advice codes of
// strat, the codes below are every code a Refusal can carry.
package refusal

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
)

// Codes lists the codes above.
var Codes = []string{PairBanned, NoOrderMode, EntryDisabled, MaxOpenOrders, MaxSimulOpen, StrategyMaxOpen,
	StrategyMaxSimulOpen, OpenDisabled, SizeRejected, LadderUnsupported, VenueMinimum}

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
	// Msg is the engine's short detail of the refusal, "advice record <id>" for an advice refusal.
	Msg string
}

// Recorder is an optional extension of strat.Host that keeps the refusals a dashboard can list. NoteRefusal
// never blocks and never panics.
type Recorder interface {
	RecordsRefusals() bool
	NoteRefusal(Refusal)
}
