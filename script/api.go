// Package script embeds a sandboxed JavaScript engine (goja) so users and
// Agents can run small pieces of logic without recompiling banbot.
//
// Every place that runs scripts is a Slot with a FIXED entry function, input
// and output contract and a capability ceiling. Capabilities are granted by Go
// when binding ctx, never by the script itself. See
// script/README.md and the script row of doc/project/README.md.
//
// This file is the CONTRACT shared by all integrations (MCP tools, strategy
// adapter, goods filter, UI, factor hooks). Keep changes backward compatible.
package script

import (
	"context"
	"errors"
	"time"

	"github.com/dop251/goja"
)

// Capability is a permission bound into ctx by the Go host.
type Capability string

const (
	CapDataRead Capability = "data.read" // read-only series/symbols/rankings (PIT enforced by host)
	CapQuery    Capability = "query"     // read-only account/orders/positions/backtest results
	CapNotify   Capability = "notify"    // send notifications
	CapTrade    Capability = "trade"     // submit trade INTENTS (never direct orders)
	CapUI       Capability = "ui"        // display commands (navigate/overlay/watchlist), no trading
	CapKV       Capability = "kv"        // per-script persistent key/value
	CapNet      Capability = "net"       // allow-listed HTTP, disabled in backtest
)

// Slot identifies one fixed script integration point.
type Slot string

const (
	SlotResearch    Slot = "research"     // one-shot analysis; entry run(ctx)
	SlotUI          Slot = "ui"           // one-shot, result pushed to a page; entry run(ctx)
	SlotFilter      Slot = "filter"       // pair filter/ranker; entry filter(ctx) -> []string|[]{symbol,score}
	SlotSignal      Slot = "signal"       // periodic signal; entry onBar(ctx)
	SlotStrategy    Slot = "strategy"     // time_series TradeStrat callbacks; onBar/onData/onOrder
	SlotEntryFilter Slot = "entry_filter" // statarb PairsSpec.EntryFilter; entry allow(ctx) -> bool
	SlotPortfolio   Slot = "portfolio"    // factor PortfolioBuilder; entry build(ctx) -> {weights}
)

// SlotSpec is the fixed contract of a Slot.
type SlotSpec struct {
	Slot      Slot
	Entry     string        // required global function name
	Allowed   []Capability  // capability ceiling for this slot
	Timeout   time.Duration // default per-call budget
	Pure      bool          // true: must be deterministic, no logs-as-effects (portfolio/entry_filter)
	InputDoc  string        // human/agent readable input schema (also served via script_api_ref)
	OutputDoc string        // human/agent readable output schema
	// NormalizeOutput validates and normalizes the raw JS return value
	// (exported to Go) into the slot's output type.
	NormalizeOutput func(raw any) (any, error)

	allowMask capMask // Allowed as a bit set, filled when the spec is registered
}

// Sub declares an auxiliary subscription (declarative, never imperative).
type Sub struct {
	Pair      string `json:"pair"`
	TimeFrame string `json:"tf"`
	Warmup    int    `json:"warmup,omitempty"`
}

// Meta is read from the script's top-level `const meta = {...}` WITHOUT
// running any host code (compiled in a bare runtime with a tiny budget).
type Meta struct {
	Name         string         `json:"name"`
	Version      int            `json:"version"`
	StateVersion int            `json:"stateVersion,omitempty"`
	Slot         Slot           `json:"slot"`
	Doc          string         `json:"doc,omitempty"`
	Capabilities []Capability   `json:"capabilities,omitempty"`
	Params       map[string]any `json:"params,omitempty"`
	TimeFrames   []string       `json:"timeframes,omitempty"`
	Warmup       int            `json:"warmup,omitempty"`
	Subs         []Sub          `json:"subs,omitempty"`
}

// Program is an immutable compiled script version. Safe for concurrent Call.
type Program struct {
	Meta   Meta
	Hash   string // sha256 of normalized source+meta, hex
	Source string
	// internal fields live in engine.go
	impl *programImpl
}

// Notice is one notification emitted by ctx.notify.
type Notice struct {
	Level   string         `json:"level"` // info|warn|error
	Message string         `json:"message"`
	Channel string         `json:"channel,omitempty"`
	Fields  map[string]any `json:"fields,omitempty"`
}

// Intent is a trade intent. It is NEVER executed by the script package; the
// IntentSink decides (strategy adapter -> EnterReq/ExitReq, signal runner ->
// RemoteCommand after pre-authorization checks).
type Intent struct {
	Action string         `json:"action"` // enter|exit
	Symbol string         `json:"symbol,omitempty"`
	Side   string         `json:"side,omitempty"` // long|short
	Tag    string         `json:"tag,omitempty"`
	Args   map[string]any `json:"args,omitempty"` // stopLossPct, takeProfitPct, costRate, leverage, ...
	// OrderID and Price address one order (ctx.exit by id, ctx.setStop); signal slot only.
	OrderID int64   `json:"orderId,omitempty"`
	Price   float64 `json:"price,omitempty"`
}

// UICmd is a display command for the UI bus (ui_cmd SSE / WS).
type UICmd struct {
	Op   string         `json:"op"` // navigate|setWatchlist|addOverlay|highlight|clear
	Args map[string]any `json:"args,omitempty"`
}

// LogLine is a captured ctx.log/console.log line.
type LogLine struct {
	Level string `json:"level"`
	Text  string `json:"text"`
}

// Providers are the Go-side implementations bound into ctx. A nil provider
// means that capability is unavailable in this call even if granted.
type Providers struct {
	Data    DataReader
	Query   Querier
	Notify  Notifier
	Intents IntentSink
	UI      UISink
	KV      KVStore
	Market  MarketReader // ctx.data.ticker/funding
}

// DataReader is the read-only data face. Implementations MUST enforce
// end <= AsOfMS, must not trigger downloads, and must return DataMissing
// errors (see ErrDataMissing) instead of empty-as-nonexistent.
type DataReader interface {
	// Series reads a K-line/custom series via DataSeries.Values semantics:
	// each row is map[string]any, custom fields and NULL preserved.
	Series(ctx context.Context, req SeriesReq) (*SeriesResult, error)
	Symbols(ctx context.Context, req SymbolsReq) ([]SymbolInfo, error)
	// RankByVolume ranks symbols by quote volume over the last Days days.
	RankByVolume(ctx context.Context, req RankReq) ([]RankRow, error)
}

type SeriesReq struct {
	Source    string // "kline" or registered custom source
	Exchange  string
	Market    string
	Symbol    string
	TimeFrame string
	StartMS   int64
	EndMS     int64 // clamped by host to AsOfMS
	Limit     int
	Fields    []string
	AsOfMS    int64 // injected by host; scripts cannot set it
}

type SeriesResult struct {
	Rows       []map[string]any `json:"rows"`
	Truncated  bool             `json:"truncated,omitempty"`
	NextCursor int64            `json:"next_cursor,omitempty"`
}

type SymbolsReq struct {
	Exchange, Market, Quote string
	Limit                   int
}
type SymbolInfo struct {
	Exchange string `json:"exchange"`
	// Market is the label of the runtime market the instrument belongs to, empty outside every market.
	Market string `json:"market,omitempty"`
	Symbol string `json:"symbol"`
	SID    int32  `json:"sid,omitempty"`
}
type RankReq struct {
	Exchange, Market string
	Days             int
	TopN             int
	AsOfMS           int64
}
type RankRow struct {
	Symbol string  `json:"symbol"`
	Value  float64 `json:"value"`
	Rank   int     `json:"rank"`
}

// Querier is the read-only account/order/backtest face.
type Querier interface {
	Positions(ctx context.Context, account string) ([]map[string]any, error)
	Orders(ctx context.Context, args map[string]any) ([]map[string]any, error)
	Balance(ctx context.Context, account string) (map[string]any, error)
}

type Notifier interface {
	Notify(ctx context.Context, n Notice) error
}

// IntentSink receives trade intents collected during a call, AFTER the call
// returns successfully (so a failing script never half-trades).
type IntentSink interface {
	Submit(ctx context.Context, scriptName string, hash string, in Intent) error
}

type UISink interface {
	Push(ctx context.Context, cmd UICmd) error
}

type KVStore interface {
	Get(ctx context.Context, key string) (any, bool, error)
	Set(ctx context.Context, key string, v any) error
	Delete(ctx context.Context, key string) error
}

// CallInput is one script invocation.
type CallInput struct {
	Slot      Slot
	Entry     string         // empty: SlotSpec.Entry; strategy slot may use onBar/onData/onOrder
	Input     map[string]any // slot input exposed as ctx.* fields (maps stay maps; no typed OHLCV fast path). Values may be Lazy or *Module
	State     map[string]any // per-owner state exposed as ctx.state (mutated in place, host persists)
	Params    map[string]any // overrides meta.params
	AsOfMS    int64          // logical clock for Date.now / data PIT
	Seed      int64          // deterministic Math.random
	SeedFunc  func() int64   // when set, evaluated at the first Math.random of the call instead of Seed (hot-path hosts avoid hashing per call)
	Timeout   time.Duration  // 0: slot default
	Providers Providers
	// Granted is the capability set the host actually grants; the effective
	// set is Granted ∩ SlotSpec.Allowed ∩ Meta.Capabilities. Anything outside
	// is not bound at all (calling it throws "capability not granted").
	Granted  []Capability
	Backtest bool // disables net, makes clock/random deterministic
}

// Lazy is an Input value materialized on the first script access in a call
// (cached for the rest of the call), so a host can keep one Input map across
// calls and compute expensive or rarely read fields only on demand.
type Lazy func() any

// ModuleSpec is a set of native methods shared by every call and runtime
// instance. The script sees one object per runtime whose methods receive the
// per-call Host of the Module that referenced the spec.
type ModuleSpec struct {
	Methods map[string]ModuleFunc
}

// ModuleFunc is one native method of a ModuleSpec. Report script errors by
// panicking with rt.NewTypeError(...) (catchable by the script).
type ModuleFunc func(host any, call goja.FunctionCall, rt *goja.Runtime) goja.Value

// Module is an Input value exposing a ModuleSpec to the script; Host is the
// receiver handed to its methods during this call (for example an indicator
// environment). Spec must stay immutable once used.
type Module struct {
	Spec *ModuleSpec
	Host any
}

// Result is the outcome of one call. Effects (Notices/Intents/UI) are returned
// and also dispatched to Providers only when the call succeeded.
type Result struct {
	Output   any           `json:"output,omitempty"` // normalized by SlotSpec.NormalizeOutput
	Logs     []LogLine     `json:"logs,omitempty"`
	Notices  []Notice      `json:"notices,omitempty"`
	Intents  []Intent      `json:"intents,omitempty"`
	UI       []UICmd       `json:"ui,omitempty"`
	KV       []KVOp        `json:"kv,omitempty"` // captured ctx.kv writes; a dry-run host applies them itself
	Duration time.Duration `json:"duration_ns"`
	Hash     string        `json:"hash"`
	DryRun   bool          `json:"dry_run,omitempty"` // effects were captured, not dispatched
}

// KVOp is one ctx.kv write of a call.
type KVOp struct {
	Key    string `json:"key"`
	Value  any    `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

// Position is one open order tracked by the engine, the element of ctx.query.positions() in signal scripts.
type Position struct {
	ID         int64    `json:"id"`
	Symbol     string   `json:"symbol"`
	Short      bool     `json:"short"`
	Strategy   string   `json:"strategy"`
	EnterPrice float64  `json:"enterPrice"`
	Amount     float64  `json:"amount"` // amount still held
	EnterAt    int64    `json:"enterAt"`
	ProfitRate *float64 `json:"profitRate"` // leveraged return of the engine; null before the entry fills
	Profit     float64  `json:"profit"`
	Leverage   float64  `json:"leverage"`
	StopPrice  float64  `json:"stopPrice"` // 0: no stop
	// SharedLot is the execution Hub's lot of the order; empty for orders that have none.
	SharedLot string `json:"sharedLot,omitempty"`
	// Reason is why an entry ended without a fill (ctx.order of onOrder with change enter_rejected); empty otherwise.
	Reason string `json:"reason,omitempty"`
}

// Map is the script view of p, with the JSON field names.
func (p Position) Map() map[string]any {
	var rate any
	if p.ProfitRate != nil {
		rate = *p.ProfitRate
	}
	m := map[string]any{"id": p.ID, "symbol": p.Symbol, "short": p.Short, "strategy": p.Strategy,
		"enterPrice": p.EnterPrice, "amount": p.Amount, "enterAt": p.EnterAt, "profitRate": rate,
		"profit": p.Profit, "leverage": p.Leverage, "stopPrice": p.StopPrice}
	if p.SharedLot != "" {
		m["sharedLot"] = p.SharedLot
	}
	if p.Reason != "" {
		m["reason"] = p.Reason
	}
	return m
}

// ScriptError is a structured, Agent-friendly error.
// ErrHostUnavailable marks a failure of a host read or action that says nothing about the script: a service it needs
// is away. Providers wrap it into their errors.
var ErrHostUnavailable = errors.New("a service of the host is unavailable")

type ScriptError struct {
	Kind    string `json:"kind"` // syntax|meta|capability|timeout|runtime|output|data_missing|limit
	Message string `json:"message"`
	Line    int    `json:"line,omitempty"`
	Col     int    `json:"col,omitempty"`
	Hint    string `json:"hint,omitempty"` // actionable fix suggestion for the Agent
	Retry   bool   `json:"retryable,omitempty"`
	// Starved marks a timeout in which the script used less than half its budget on the CPU: the host was too busy
	// or a read too slow. It says nothing against the script.
	Starved bool `json:"starved,omitempty"`
	// Unavailable marks a failure caused by ErrHostUnavailable.
	Unavailable bool `json:"-"`
	// CPU is what a timed-out call used on its thread and Budget what it was allowed; a host bounds the Starved
	// exemption with them.
	CPU    time.Duration `json:"-"`
	Budget time.Duration `json:"-"`
}

func (e *ScriptError) Error() string { return e.Kind + ": " + e.Message }

// Entry points implemented in engine.go -------------------------------------

// Compile parses, compiles and reads meta (no host code runs). The slot is
// taken from meta.slot; if slotHint != "" it must match.
//   func Compile(name, source string, slotHint Slot) (*Program, error)
//
// Call runs one entry. dryRun=true captures effects without dispatching.
//   func (p *Program) Call(ctx context.Context, in CallInput, dryRun bool) (*Result, error)
//
// Spec returns the fixed contract of a slot.
//   func Spec(s Slot) (SlotSpec, bool)
//   func Specs() []SlotSpec
//
// Confirm decides whether a state-changing operation needs explicit user
// confirmation (see confirm.go). Pure function, used by MCP/Telegram/UI.
//   func Confirm(op Operation) ConfirmDecision
//
// Store (store.go) persists append-only versions; Registry (registry.go)
// holds the live version per name with atomic hot swap and rollback.

// Operation describes a state-changing request for the confirmation policy.
type Operation struct {
	Kind         string // put|activate|rollback|disable|run_effects
	Slot         Slot
	Capabilities []Capability
	LiveAccount  bool // real money account involved
	DryRunEnv    bool // paper/dry_run/backtest environment
	Replacing    bool // replaces an active version
	// PreAuthorized reports that a valid, human-created pre-authorization
	// rule covers this script version on the account. Only meaningful with
	// LiveAccount; without it trade on a real account stays blocked.
	PreAuthorized bool
	// PreAuthSummary is a one-line description of the covering rule(s)
	// (ids and limits) shown in the confirmation preview.
	PreAuthSummary string
}

type ConfirmDecision struct {
	Required bool     `json:"required"`
	Reasons  []string `json:"reasons,omitempty"`
	// ReasonCodes is parallel to Reasons: stable machine-readable codes.
	ReasonCodes []string `json:"reason_codes,omitempty"`
	// Blocked means not allowed at all in this environment (e.g. trade on a
	// real account before pre-authorization rules exist).
	Blocked      bool     `json:"blocked,omitempty"`
	BlockedWhy   string   `json:"blocked_why,omitempty"`
	BlockedCode  string   `json:"blocked_code,omitempty"`
	PreviewHints []string `json:"preview_hints,omitempty"` // what the confirmation UI must show
	// HintCodes is parallel to PreviewHints.
	HintCodes []string `json:"hint_codes,omitempty"`
}
