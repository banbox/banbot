package advice

import (
	"encoding/json"
	"unicode/utf8"
)

// Kind selects what a decision may change.
type Kind string

const (
	KindPosture Kind = "posture"
	KindEntry   Kind = "entry_review"
	KindExit    Kind = "exit_review"
	// KindPropose asks for an entry: the model picks only the direction, a fraction of a code-supplied
	// maximum size and a stop price inside a code-supplied distance.
	KindPropose Kind = "entry_proposal"
)

const (
	SideLong  = "long"
	SideShort = "short"
)

// BudgetClass is what a daily budget covers: the records of one class never count against the limits of another.
type BudgetClass string

const (
	BudgetPosture BudgetClass = "posture"
	BudgetReview  BudgetClass = "review"  // the reviews of single orders
	BudgetPropose BudgetClass = "propose" // the proposals of entries
)

// Class is the budget a kind of decision is paid from.
func (k Kind) Class() BudgetClass {
	switch k {
	case KindEntry, KindExit:
		return BudgetReview
	case KindPropose:
		return BudgetPropose
	}
	return BudgetPosture
}

// Point identifies one decision point; replay looks decisions up by its Key.
type Point struct {
	Kind       Kind   `json:"kind"`
	Policy     string `json:"policy"` // run_policy ID
	Account    string `json:"account"`
	Instrument string `json:"instrument"` // <market>@<symbol>; a posture may use "*"
	TimeFrame  string `json:"timeframe"`  // empty for a posture
	BarEndMS   int64  `json:"bar_end_ms"` // close of the triggering bar; the tick time for a posture
	Tag        string `json:"tag"`        // entry or order tag; empty for a posture
	Side       string `json:"side"`       // long | short | ""
	Seq        int    `json:"seq"`        // ordinal among asks with the same other fields, from 0
}

// validText reports whether every text field is valid UTF-8; other bytes would be rewritten when stored.
func (p Point) validText() bool {
	for _, s := range []string{string(p.Kind), p.Policy, p.Account, p.Instrument, p.TimeFrame, p.Tag, p.Side} {
		if !utf8.ValidString(s) {
			return false
		}
	}
	return true
}

// Key is the canonical form of the point. It leaves out Account, so that a recording of one account replays
// under another name; recordings of several accounts have to be exported one account at a time. A point with
// a field that is not valid UTF-8 has the key "".
func (p Point) Key() string {
	if !p.validText() {
		return ""
	}
	data, err := json.Marshal([]any{p.Kind, p.Policy, p.Instrument, p.TimeFrame, p.BarEndMS, p.Tag, p.Side, p.Seq})
	if err != nil { // strings and integers always marshal
		return ""
	}
	return string(data)
}

// Status is the outcome of a decision. Only StatusOK carries a usable verdict.
type Status string

const (
	StatusPending    Status = "pending"     // stored before the call, not finished yet
	StatusOK         Status = "ok"          // answered in time and accepted by Validate
	StatusTimeout    Status = "timeout"     // no answer before the deadline
	StatusInvalid    Status = "invalid"     // the answer broke a rule or was cut off
	StatusRefused    Status = "refused"     // the model refused
	StatusError      Status = "error"       // the request, the backend or the store failed
	StatusOverBudget Status = "over_budget" // not asked: the daily budget is used up
	StatusStale      Status = "stale"       // for callers: answered, but what it judged has changed
	StatusExpired    Status = "expired"     // not asked: the deadline had already passed
	StatusAbandoned  Status = "abandoned"   // cancelled, or left pending by a stopped process
	StatusMiss       Status = "miss"        // for callers: the replay has no record for the point
)

// Reason codes of an entry proposal that brought no entry. The Error of its record starts with "<code>: "; a
// code of a failed call (CallError.Code) is used as it is, and ReasonCode reads either back.
const (
	CodeModelNone       = "model_none" // the answer was none
	CodeBadJSON         = "bad_json"
	CodeBadField        = "bad_field"
	CodeBadCommon       = "bad_common" // confidence or reason
	CodeBadAction       = "bad_action"
	CodeBadRatio        = "bad_ratio"
	CodeBadStopSide     = "bad_stop_side" // the stop is missing, not positive or on the wrong side
	CodeBadStopDistance = "bad_stop_distance"
	CodeBadSide         = "bad_side"    // a direction that is not allowed here
	CodeExtraField      = "extra_field" // a field the action does not take
	CodeIncomplete      = "incomplete"
)

// Mode says how the caller uses the verdicts it records.
type Mode string

const (
	ModeShadow Mode = "shadow"
	ModePaper  Mode = "paper"
	ModePush   Mode = "push" // a posture computed outside and pushed in
)

// Effect is what a verdict did to trading. The engine writes EffectNone; the caller reports the rest
// through Store.Mark.
type Effect string

const (
	EffectNone      Effect = "none"
	EffectPassed    Effect = "passed"
	EffectReduced   Effect = "reduced"
	EffectBlocked   Effect = "blocked"
	EffectExited    Effect = "exited"
	EffectStopMoved Effect = "stop_moved"
	EffectDropped   Effect = "dropped"
	EffectStopHeld  Effect = "stop_held" // a looser stop of the strategy was held back
)

// SchemaVersion is the version of the Record layout.
const SchemaVersion = 1

// Record is one stored decision; the JSONL form uses the same field names as the SQLite table.
type Record struct {
	ID            string `json:"id"`
	SchemaVersion int    `json:"schema_version"`
	Point
	// Identity names the run that recorded it, "" in a record of a version without it. Several bots may share a store
	// and an account name; what one decided never belongs to another.
	Identity      string `json:"identity,omitempty"`
	Key           string `json:"key"`
	Mode          Mode   `json:"mode"`
	PromptID      string `json:"prompt_id"`
	PromptVersion string `json:"prompt_version"`
	SystemHash    string `json:"system_hash"`
	// System is the prompt text behind SystemHash. The store keeps it once per hash; it is not part of the
	// record when read back.
	System            string   `json:"-"`
	InputJSON         string   `json:"input_json"` // the user message sent to the model
	MarketHash        string   `json:"market_hash"`
	AccountHash       string   `json:"account_hash"`
	ResponseText      string   `json:"response_text"` // untrusted model text, at most 16 KiB
	ResponseTruncated bool     `json:"response_truncated"`
	ModelEntry        string   `json:"model_entry"`
	Model             string   `json:"model"`
	InTokens          *int     `json:"in_tokens"`
	OutTokens         *int     `json:"out_tokens"`
	UsageKnown        bool     `json:"usage_known"`
	CostUSD           *float64 `json:"cost_usd"`
	AskedMS           int64    `json:"asked_ms"`
	AnsweredMS        int64    `json:"answered_ms"`
	LatencyMS         int64    `json:"latency_ms"`
	VisibleAtMS       int64    `json:"visible_at_ms"` // when the answer was stored; nothing may act on it earlier
	ExpiresAtMS       int64    `json:"expires_at_ms"`
	Status            Status   `json:"status"`
	Error             string   `json:"error"`
	// ErrorCode is the CallError.Code of a failed call. Only the record Ask returns has it; Error starts with it.
	ErrorCode string  `json:"-"`
	Verdict   Verdict `json:"verdict_json"`
	Reason    string  `json:"reason"` // normalised reason of an ok answer, untrusted; show this one
	Effect    Effect  `json:"effect"`
	OrderID   string  `json:"order_id"`
	SourceRef string  `json:"source_ref"` // origin of a pushed posture
	// Charge is what the record counts against the daily budget.
	Charge Usage `json:"charge"`
	// Sent is true in the record Ask returns when the model was called. It is not stored.
	Sent bool `json:"-"`
}

// Usage is the consumption counted against a Budget. Calls of unknown usage count with their reservation.
type Usage struct {
	Calls  int     `json:"calls"`
	Tokens int64   `json:"tokens"`
	USD    float64 `json:"usd"`
	// EstimatedUSD is the part of USD that is no reported cost: what is reserved for calls whose cost is unknown. Only
	// totals have it; for one record it is Charge.USD without CostUSD.
	EstimatedUSD float64 `json:"estimated_usd,omitempty"`
}

// Budget limits one UTC day. CallsPerDay and TokensPerDay must be positive; USDPerDay 0 means no money limit.
type Budget struct {
	CallsPerDay  int
	TokensPerDay int64
	USDPerDay    float64
}

func (b Budget) exceededBy(used, next Usage) bool {
	// compared as next > cap - used, which cannot overflow for non-negative consumption
	return next.Calls > b.CallsPerDay-used.Calls || next.Tokens > b.TokensPerDay-used.Tokens ||
		b.USDPerDay > 0 && next.USD > b.USDPerDay-used.USD
}

// Query filters stored records; zero fields do not filter. Records are ordered by ask time.
type Query struct {
	ID         string
	Kind       Kind
	Policy     string
	Account    string
	Identity   string
	Instrument string
	Status     Status
	FromMS     int64  // asked_ms >= FromMS
	ToMS       int64  // asked_ms < ToMS
	Cursor     string // ID of the last record of the previous page
	Newest     bool   // newest first
	Limit      int    // 0 = all
}
