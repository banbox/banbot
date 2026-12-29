package signal

import (
	"errors"

	"github.com/banbox/banbot/script"
)

// Types of rule triggers, limits, events and replay. ErrNotSupported marks what a host does not do: it refuses such
// a configuration instead of running without it.
var ErrNotSupported = errors.New("scriptsignal: not supported yet")

// TriggerKind is the value of ctx.trigger.
type TriggerKind string

const (
	TriggerBar   TriggerKind = "bar"
	TriggerCron  TriggerKind = "cron"
	TriggerTick  TriggerKind = "tick"
	TriggerOrder TriggerKind = "order"
)

// PairsPositions as the only element of Activation.Pairs scopes a rule to the symbols with open orders.
const PairsPositions = "$positions"

// Order changes that trigger onOrder.
const (
	OrderEnterFill = "enter_fill"
	OrderExitFill  = "exit_fill"
	// OrderEnterRejected is an entry that ended without any fill: refused by the engine or the venue, expired or
	// cancelled. ctx.order.reason says why.
	OrderEnterRejected = "enter_rejected"
)

// OrderEvent is one order change offered to onOrder rules (ctx.change and ctx.order).
type OrderEvent struct {
	Account string          `json:"account"`
	Change  string          `json:"change"`
	Order   script.Position `json:"order"`
	// of an exit fill: why the order closed and at what average price; Order holds the realised result
	ExitTag   string  `json:"exit_tag,omitempty"`
	ExitPrice float64 `json:"exit_price,omitempty"`
}

// Limits bound what a rule may do. Zero means no limit, except MaxLeverage where it means 1.
type Limits struct {
	MaxLeverage   float64 `json:"max_leverage,omitempty"`
	MaxFires      int     `json:"max_fires,omitempty"` // per FireWindowSec; exits are never counted
	FireWindowSec int64   `json:"fire_window_sec,omitempty"`
	CooldownSec   int64   `json:"cooldown_sec,omitempty"` // between firings of one symbol; exits are never held
	Once          bool    `json:"once,omitempty"`
}

// OrderFilter narrows the orders a rule sees; empty fields match everything.
type OrderFilter struct {
	Strategy string `json:"strategy,omitempty"`
	Side     string `json:"side,omitempty"` // long|short
}

// Event kinds.
const (
	EventNotice       = "notice"
	EventSubmitted    = "submitted"
	EventBlocked      = "blocked"
	EventFailed       = "failed"
	EventWouldEnter   = "would_enter"
	EventWouldExit    = "would_exit"
	EventWouldSetStop = "would_set_stop"
	EventAutoDisabled = "auto_disabled"
	EventState        = "state"
	// EventClosed records an order closed by a rule's stop or exit, or by the stop guard: detail.reason is the exit
	// tag, detail.profit and detail.profit_rate the realised result.
	EventClosed = "closed"
	// EventProtectionLost says a trading rule stopped doing what it did: detail.reason is auto_disabled, removed,
	// version_rejected or starved (the host is too busy to evaluate it); detail.exits_only says the previous version still closes and protects.
	EventProtectionLost = "protection_lost"
	// EventStopEditFailed says a stop or take-profit change of an order a rule owns was finally not applied: the
	// protection held before stays in force. detail.reason is why.
	EventStopEditFailed = "stop_edit_failed"
	// EventSuspended says a rule cannot run because a service of its host is away. It is not counted against the
	// rule, and EventResumed follows by itself.
	EventSuspended = "suspended"
	EventResumed   = "resumed"
)

// Event is one firing, intent result or state change of a rule.
type Event struct {
	Seq     int64          `json:"seq"` // monotonic per journal, survives restarts
	TS      int64          `json:"ts"`
	Rule    string         `json:"rule"`
	Version int            `json:"version"`
	Hash    string         `json:"hash"`
	Kind    string         `json:"kind"`
	Account string         `json:"account,omitempty"`
	Symbol  string         `json:"symbol,omitempty"`
	Level   string         `json:"level,omitempty"`
	Message string         `json:"message,omitempty"`
	Detail  map[string]any `json:"detail,omitempty"`
	OrderID int64          `json:"order_id,omitempty,string"`
	// SharedLot is the execution Hub's lot of the order, to link the event with the bot's orders.
	SharedLot string `json:"shared_lot,omitempty"`
}

// EventJournal stores events durably.
type EventJournal interface {
	Append(e Event) (seq int64, err error) // assigns Seq
	After(after int64, limit int) ([]Event, error)
}

// IntentResult is what became of an accepted intent.
type IntentResult struct {
	Submitted bool    `json:"submitted"`
	OrderIDs  []int64 `json:"order_ids,omitempty"` // when the sink knows them
	// SharedLots are the execution Hub lots of OrderIDs, when the sink knows them.
	SharedLots []string `json:"shared_lots,omitempty"`
}

// Protector is an IntentSink that knows which positions a script opened itself: exits and stop tightening on them
// only reduce risk and need no pre-authorization.
type Protector interface {
	Protects(call IntentCall) bool
}

// EntryResolver is an IntentSink that can tell which order an entry command created, once it has one.
type EntryResolver interface {
	EntryOrder(call IntentCall) (orderID int64, sharedLot string, ok bool)
}

// SyntheticPosition is the position a replayed rule sees.
type SyntheticPosition struct {
	Symbol     string  `json:"symbol,omitempty"` // required when the rule is scoped to $positions
	Side       string  `json:"side"`             // long|short
	EntryPrice float64 `json:"entry_price"`
	EntryAt    int64   `json:"entry_at"`
}

// ReplayInput evaluates a rule over history, capturing every effect.
type ReplayInput struct {
	Spec           Spec
	Bars           BarReader
	Indicators     func(symbol, tf string, bars []map[string]any) any
	FromMS, ToMS   int64
	Position       *SyntheticPosition
	MaxEvaluations int
	// Data, when set, builds ctx.data.series/symbols/rankByVolume (reads are clamped to the replayed time).
	Data func() script.DataReader
}

// ActionCount is how many intents of one action a replay accepted and refused.
type ActionCount struct {
	Accepted int `json:"accepted"`
	Refused  int `json:"refused"`
	// Reasons are the first distinct reasons the refused intents were refused for (at most actionReasonsMax).
	Reasons []string `json:"reasons,omitempty"`
}

const actionReasonsMax = 3

// ReplayResult shows behaviour, not profit.
type ReplayResult struct {
	Hash        string   `json:"hash"`
	Evaluations int      `json:"evaluations"`
	Fires       int      `json:"fires"`
	Events      []Event  `json:"events"`
	Errors      []string `json:"errors,omitempty"`
	// Actions counts the trade intents of the replay per action (enter, exit, set_stop) that the activation
	// accepted or refused. A rule with refused actions and none accepted has not been shown to work; a host that
	// arms a rule requires acceptance of what it is meant to do. Entries held by the rule's own cooldown or fire
	// limit, repeats of an action already taken, stops that would not tighten and intents after the synthetic
	// position closed count as neither.
	Actions       map[string]ActionCount `json:"actions,omitempty"`
	MaxDurationMS int64                  `json:"max_duration_ms"`
	Approximate   bool                   `json:"approximate,omitempty"` // tick rules replayed on 1m bars
	Truncated     bool                   `json:"truncated,omitempty"`
	Notes         []string               `json:"notes,omitempty"` // what the replay could not reproduce
	// Incomplete says what the replay did not see: missing bars, evaluations without data, the time limit. A replay
	// with any entry has not tested the rule.
	Incomplete []string `json:"incomplete,omitempty"`
	// StarvedEvaluations counts the calls that ran out of time without using it (script.ScriptError.Starved): the host,
	// not the script. They are not in Evaluations or Errors; Incomplete says so.
	StarvedEvaluations int `json:"starved_evaluations,omitempty"`
	// Position is the synthetic position used, with the price and time filled in.
	Position *SyntheticPosition `json:"position,omitempty"`
}
