// Package scriptmcp implements the script MCP tools shared by the research
// (web/dev) and live (web/live) registries. It owns the tool input types,
// handlers, run log and idempotency ledger. Script storage, the live version
// registry, providers and approvals are injected through Env, so the same
// handlers serve both hosts and stay testable without the JS engine.
package scriptmcp

import (
	"context"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/script"
)

const (
	// SyncBudget is the wall-clock budget of one synchronous script_run.
	SyncBudget = 8 * time.Second
	// MaxResultBytes caps the JSON size of one synchronous script_run result.
	MaxResultBytes = 1 << 20
	// MaxSourceBytes caps the size of a submitted script source.
	MaxSourceBytes = 256 << 10
	maxLogLines    = 200
)

// Engine is the part of package script the tools need. DefaultEngine returns
// the real implementation; tests inject a fake.
type Engine interface {
	Compile(name, source string, slotHint script.Slot) (*script.Program, error)
	Call(ctx context.Context, p *script.Program, in script.CallInput, dryRun bool) (*script.Result, error)
	Specs() []script.SlotSpec
	Confirm(op script.Operation) script.ConfirmDecision
}

// Version is one immutable stored script version.
type Version struct {
	Name         string              `json:"name"`
	Version      int                 `json:"version"`
	Hash         string              `json:"hash"`
	Slot         script.Slot         `json:"slot"`
	Capabilities []script.Capability `json:"capabilities,omitempty"`
	Meta         script.Meta         `json:"meta"`
	Source       string              `json:"source,omitempty"`
	Note         string              `json:"note,omitempty"`
	Author       string              `json:"author,omitempty"`
	CreatedMS    int64               `json:"created_ms"`
}

// Active describes the live version of a script name.
type Active struct {
	Name         string              `json:"name"`
	Version      int                 `json:"version"`
	Hash         string              `json:"hash"`
	Slot         script.Slot         `json:"slot"`
	Capabilities []script.Capability `json:"capabilities,omitempty"`
	Symbols      []string            `json:"symbols,omitempty"`
	Timeframes   []string            `json:"timeframes,omitempty"`
	Cron         string              `json:"cron,omitempty"`
	TickMS       int64               `json:"tick_ms,omitempty"`
	OrderEvents  []string            `json:"order_events,omitempty"`
	ActivatedMS  int64               `json:"activated_ms"`
}

// PutRequest appends one version. Appending a source whose hash equals the
// latest version of the name must return that version with created=false.
type PutRequest struct {
	Name    string
	Source  string
	Program *script.Program
	Note    string
	Author  string
}

// Store persists append-only script versions.
type Store interface {
	Put(ctx context.Context, req PutRequest) (v Version, created bool, err error)
	// Get returns the given version, or the latest one when version <= 0.
	Get(ctx context.Context, name string, version int) (Version, error)
	List(ctx context.Context) ([]Version, error)                 // latest version of every name, without Source
	History(ctx context.Context, name string) ([]Version, error) // all versions, oldest first, without Source
}

// Activation is the trigger scope recorded when a version goes live.
type Activation struct {
	Symbols    []string
	Timeframes []string
	Cron       string
	// TickMS and OrderEvents start the onTick and onOrder entries of a signal script.
	TickMS      int64
	OrderEvents []string
	// Fields below only bind a confirmation to its context; the registry
	// ignores them. PrevHash is the hash of the version being replaced (the
	// diff the reviewer saw), PreAuthRules the covering rule ids.
	Account      string
	Carrier      string
	MaxCost      float64
	PrevHash     string
	PreAuthRules []string
}

// Registry holds the live version per script name.
type Registry interface {
	Active(name string) (Active, bool)
	ActiveAll() []Active
	Activate(ctx context.Context, v Version, act Activation) error
	// Rollback re-activates an older version of the active name.
	Rollback(ctx context.Context, v Version) error
	Disable(ctx context.Context, name string) error
}

// ApprovalRequest is a confirmation the operator must grant out of band.
type ApprovalRequest struct {
	Kind        string // activate|rollback|disable
	Name        string
	Version     int
	Hash        string
	Fingerprint string
	Reasons     []string
	Hints       []string
	// Trigger and capabilities of the version under review, so the approver sees what it will run on.
	Symbols      []string
	Timeframes   []string
	Cron         string
	Capabilities []script.Capability
	// Slot and Subs say what the trigger symbols bound: Subs are the pairs the script itself subscribes to.
	Slot        script.Slot
	Subs        []string
	Principal   string
	Idempotency string
	// Account is the real account the operation concerns.
	Account string
	// Apply performs the change once a human approved it (the same closure the
	// tool would run for a confirmed change). Nil when the operation cannot be
	// deferred.
	Apply func(ctx context.Context) error
	// Recheck recomputes the fingerprint from the CURRENT script, registry and
	// pre-authorization state; the approver refuses to apply when it differs
	// from Fingerprint (stale approval).
	Recheck func(ctx context.Context) (string, error)
}

// Approver turns a Required confirmation into a pending operator approval and
// returns the preview payload for the caller (e.g. approval_id/url).
type Approver interface {
	Request(ctx context.Context, req ApprovalRequest) (map[string]any, error)
}

// AuditEvent is one audited script operation or denial.
type AuditEvent struct {
	Tool        string
	Principal   string
	Name        string
	Version     int
	Hash        string
	Outcome     string // ok|denied|confirmation_required|blocked|error
	Detail      string
	Idempotency string
}

// Env wires the tools to one host. Kind is "dev" or "live".
type Env struct {
	Kind     string
	Engine   Engine
	Store    Store
	Registry Registry
	// Runs is the run log; created on first use when nil.
	Runs *RunLog
	// Providers builds the read-only providers bound into script_run. Effects
	// are always captured (dry run), so notify/trade/ui sinks are not needed.
	Providers func(ctx context.Context) script.Providers
	// Ceiling limits the capabilities script_run grants (before the slot
	// ceiling and meta intersection). nil grants everything except net.
	Ceiling []script.Capability
	// LiveAccount reports whether a real-money account is involved.
	LiveAccount func(ctx context.Context) bool
	// DryRunEnv marks paper/dry_run/backtest style environments.
	DryRunEnv bool
	// PreAuth reports the valid pre-authorization rules (ids and a one-line
	// summary) that cover this script version on the real account. nil or no
	// ids keeps trade on a real account blocked. Rules are created by humans
	// only; this hook is read-only.
	PreAuth func(account, name, hash string) (ids []string, summary string)
	// Account names the real account of this host (for fingerprints/approvals).
	Account func(ctx context.Context) string
	// Gate refuses a state change before anything is decided about it. kind is activate, rollback or disable,
	// requested the version the caller named (0: the latest). nil refuses nothing.
	Gate func(ctx context.Context, kind string, requested int) error
	// Principal identifies the caller for idempotency scoping and audit. An
	// error denies the call.
	Principal func(ctx context.Context) (string, error)
	// Approver handles Required confirmations. nil means the host has no
	// approval path: dev falls back to fingerprint echo, live reports
	// unavailable rather than pretending to approve.
	Approver Approver
	Audit    func(ctx context.Context, ev AuditEvent)
	Now      func() time.Time
	// TaskSubmitter converts an oversized or async run into a persistent task;
	// nil reports the task tier as unavailable.
	TaskSubmitter TaskSubmitter

	ledger  Ledger
	runOnce sync.Once
}

func (e *Env) engine() Engine {
	if e.Engine != nil {
		return e.Engine
	}
	return DefaultEngine()
}

func (e *Env) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

func (e *Env) runs() *RunLog {
	e.runOnce.Do(func() {
		if e.Runs == nil {
			e.Runs = NewRunLog(500)
		}
	})
	return e.Runs
}

// RunRequest is the input of script_run and of the task submitter.
type RunRequest struct {
	Slot    string         `json:"slot,omitempty" jsonschema:"Slot name; required with source unless meta.slot is declared. Must match meta.slot"`
	Source  string         `json:"source,omitempty" jsonschema:"Script source to validate and run. Provide either source or name"`
	Name    string         `json:"name,omitempty" jsonschema:"Stored script name to run instead of source"`
	Version int            `json:"version,omitempty" jsonschema:"Stored version; 0 selects the latest"`
	Hash    string         `json:"hash,omitempty" jsonschema:"Optional hash pin; the run is refused when the stored version differs"`
	Params  map[string]any `json:"params,omitempty" jsonschema:"Overrides meta.params"`
	Input   map[string]any `json:"input,omitempty" jsonschema:"Slot input exposed as ctx fields, e.g. pairs, symbol, tf"`
	AsOfMS  int64          `json:"asof_ms,omitempty" jsonschema:"Logical clock in Unix ms; data reads are clamped to it. Defaults to now"`
	// Async forces the task tier instead of the synchronous tier.
	Async          bool   `json:"async,omitempty" jsonschema:"Submit as a task instead of running synchronously"`
	IdempotencyKey string `json:"idempotency_key,omitempty" jsonschema:"Optional key used when the run is converted to a task"`
}

// TaskSubmitter converts an oversized or async run into a persistent task and
// returns its ID. web/dev supplies the implementation through Env.TaskSubmitter.
type TaskSubmitter func(ctx context.Context, req RunRequest) (taskID string, err error)

// BindLiveEnv binds (nil unbinds) the live host wiring template of one runtime (entry owns the live runtime
// composition). Tools registered before the call start working as soon as it is bound; until then they return
// unavailable. The template lives in the runtime's trading state, so runtimes of independent owners never see
// each other's; the dev host holds its own Env on the DevServer.
func BindLiveEnv(s *biz.TradingState, e *Env) { biz.SlotOf[Env](s).Store(e) }

// LiveEnvOf returns the live wiring template bound to a runtime (nil when none).
func LiveEnvOf(s *biz.TradingState) *Env { return biz.SlotOf[Env](s).Load() }

// Derive returns a new Env sharing e's store, registry, providers and run log
// but with fresh idempotency state, for hosts that bind per-handler identity
// and environment flags onto a template.
func (e *Env) Derive() *Env {
	return &Env{Kind: e.Kind, Engine: e.Engine, Store: e.Store, Registry: e.Registry, Runs: e.runs(),
		Providers: e.Providers, Ceiling: e.Ceiling, LiveAccount: e.LiveAccount, DryRunEnv: e.DryRunEnv,
		Principal: e.Principal, Gate: e.Gate, Approver: e.Approver, TaskSubmitter: e.TaskSubmitter, Audit: e.Audit, Now: e.Now, PreAuth: e.PreAuth, Account: e.Account}
}
