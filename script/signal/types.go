// Package scriptsignal runs signal-slot scripts in live mode: it triggers each
// enabled script after a bar closes (or on a cron schedule), runs it in a
// sandbox and turns its effects into throttled notifications and trade
// INTENTS. Intents are never executed here; they are handed to an IntentSink
// (the remote command service) after the pre-authorization checks.
//
// The package depends only on the script contract and small interfaces, so the
// live wiring (data, notifications, remote commands) stays in package live.
package signal

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/banbox/banbot/script"
)

// ErrDataNotReady means the closed bar a trigger refers to is not readable yet.
// The runner retries within its data wait budget and never counts it as a
// script failure.
var ErrDataNotReady = errors.New("closed bar not ready")

// Env describes the account the signal runner is bound to.
type Env struct {
	Real     bool // real-money env (run_env prod/test): trade needs a valid pre-authorization rule
	DryRun   bool // paper / dry_run
	ReadOnly bool // no order manager, no-trade or takeover account: trade is always disabled
	Testnet  bool // exchange test network: Real is set too, but no real money is at stake
}

// Activation is the run configuration of one enabled script.
type Activation struct {
	Account      string              `json:"account,omitempty"`
	Pairs        []string            `json:"pairs,omitempty"`
	TimeFrames   []string            `json:"timeframes,omitempty"` // empty: meta.timeframes, then meta.subs
	Cron         string              `json:"cron,omitempty"`       // optional 6-field cron (seconds first)
	Capabilities []script.Capability `json:"capabilities,omitempty"`
	Carrier      string              `json:"carrier,omitempty"`  // strategy job name that carries entries/exits
	MaxCost      float64             `json:"max_cost,omitempty"` // per entry cost cap (quote currency)
	Confirmed    bool                `json:"confirmed,omitempty"`
	Actor        string              `json:"actor,omitempty"`
	Source       string              `json:"source,omitempty"`
	UpdatedMS    int64               `json:"updated_ms,omitempty"`

	// Rule settings. The runner enforces all of them; Validate refuses values it cannot honour.
	Params      map[string]any `json:"params,omitempty"`  // overrides of meta.params
	TickMS      int64          `json:"tick_ms,omitempty"` // onTick interval
	OrderEvents []string       `json:"order_events,omitempty"`
	DryRun      bool           `json:"dry_run,omitempty"` // record would_* events instead of submitting
	ExpiresMS   int64          `json:"expires_ms,omitempty"`
	Limits      Limits         `json:"limits,omitzero"`
	OrderFilter *OrderFilter   `json:"order_filter,omitempty"`
}

// HasCap reports whether the activation grants c.
func (a Activation) HasCap(c script.Capability) bool {
	for _, x := range a.Capabilities {
		if x == c {
			return true
		}
	}
	return false
}

// Caller is the part of *script.Program the runner needs.
type Caller interface {
	Call(ctx context.Context, in script.CallInput, dryRun bool) (*script.Result, error)
}

// Spec is one enabled signal script version plus its run configuration.
type Spec struct {
	ID   string // registry name
	Hash string // version hash
	Meta script.Meta
	Prog Caller
	Act  Activation
	// ExitsOnly runs the script without letting it open (a rule whose newer version was rejected).
	ExitsOnly bool
}

// SpecFromProgram builds a Spec from a compiled program.
func SpecFromProgram(p *script.Program, act Activation) Spec {
	return Spec{ID: p.Meta.Name, Hash: p.Hash, Meta: p.Meta, Prog: p, Act: act}
}

// RunReport is one executed trigger: Result is nil when Err is not.
type RunReport struct {
	Name, Hash string
	TimeMS     int64
	Duration   time.Duration
	Result     *script.Result
	Err        error
}

// BarReader returns closed bars. rows are ascending, the last one must open at
// expectOpenMS, otherwise the reader returns ErrDataNotReady.
type BarReader interface {
	ClosedBars(ctx context.Context, pair, tf string, expectOpenMS int64, limit int) ([]map[string]any, error)
}

// Message is one notification ready for delivery.
type Message struct {
	Account    string
	Script     string
	Hash       string
	Version    int
	Symbol     string
	TimeFrame  string
	Level      string
	Text       string
	Fields     map[string]any
	Suppressed int // messages dropped by the throttle since the previous delivery
	TimeMS     int64
}

// NotifySink delivers a notification (rpc.SendMsg in live wiring).
type NotifySink func(Message)

// IntentCall is one trade intent of a successful script call.
type IntentCall struct {
	Script    string
	Hash      string
	Event     string // bar open ms or cron fire ms
	Seq       int    // index within the call
	Symbol    string
	TimeFrame string
	Intent    script.Intent
	Act       Activation
	Env       Env
	Managed   bool // from a site-managed rule: testnet needs no pre-authorization, max_leverage applies
}

// CommandID is the stable identity of the intent: script/version/event/seq.
func (c IntentCall) CommandID() string {
	h := c.Hash
	if len(h) > 12 {
		h = h[:12]
	}
	prefix := "script/"
	if c.Managed {
		prefix = "rule/" // a rule and a local script may share a name
	}
	return prefix + c.Script + "/" + h + "/" + c.Event + "/" + strconv.Itoa(c.Seq) + "/" + c.Symbol
}

// IntentSink executes (or queues) an authorized intent.
type IntentSink interface {
	SubmitIntent(ctx context.Context, call IntentCall) (IntentResult, error)
}

// FailureReporter receives per-script failures (script.Registry.ReportFailure).
// rolledBack reports that the registry switched the script to another version,
// so the runner must re-read the enabled set.
type FailureReporter interface {
	ReportFailure(id, hash string, err error) (rolledBack bool)
	ReportSuccess(id, hash string)
}

// StateStore persists ctx.state per script and {symbol, tf}.
type StateStore interface {
	Load(id, key string, stateVersion int) map[string]any
	Save(id, key, hash string, stateVersion int, state map[string]any) error
	Delete(id string) error
}

// Status is the last-run snapshot of one script.
type Status struct {
	ID         string        `json:"id"`
	Hash       string        `json:"hash"`
	Version    int           `json:"version"`
	Pairs      []string      `json:"pairs,omitempty"`
	TimeFrames []string      `json:"timeframes,omitempty"`
	Cron       string        `json:"cron,omitempty"`
	CanTrade   bool          `json:"can_trade"`
	TradeNote  string        `json:"trade_note,omitempty"`
	Runs       int64         `json:"runs"`
	Failures   int64         `json:"failures"`
	Skipped    int64         `json:"skipped"`
	Dropped    int64         `json:"dropped"`
	Notices    int64         `json:"notices"`
	Suppressed int64         `json:"suppressed"`
	Intents    int64         `json:"intents"`
	Blocked    int64         `json:"blocked_intents"`
	LastRunMS  int64         `json:"last_run_ms,omitempty"`
	LastOK     bool          `json:"last_ok"`
	LastErr    string        `json:"last_error,omitempty"`
	LastDur    time.Duration `json:"last_duration_ns,omitempty"`
}
