package safeguard

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/scriptmcp"
)

// scriptProposalTTL is how long a proposal or approval waits for a human.
var scriptProposalTTL = 10 * time.Minute

const (
	scriptPendingMax     = 20
	scriptMaxProposeHour = 7 * 24
	// No applicant, and not all paired keys together, may fill the queue against the others.
	scriptPendingPerApplicant = 10
	scriptPendingAllKeys      = 12
)

// scriptPending is one operation waiting for a human (a rule proposal or a
// confirmation-required script change). Pending items live in memory only: a
// restart discards them, so none can be approved afterwards, and the Agent has
// to ask again.
type ScriptPending struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"` // preauth|activate|rollback|disable
	Status    string `json:"status"`
	Account   string `json:"account"`
	Applicant string `json:"applicant"`
	Actor     string `json:"actor"`
	// Key is the paired AI client key behind Applicant, when there is one.
	Key         *approval.Key `json:"key,omitempty"`
	CreatedMS   int64         `json:"created_at_ms"`
	ExpiresMS   int64         `json:"expires_at_ms"`
	DecidedBy   string        `json:"decided_by,omitempty"`
	DecidedMS   int64         `json:"decided_at_ms,omitempty"`
	Reason      string        `json:"reason,omitempty"`
	Script      string        `json:"script"`
	Version     int           `json:"version,omitempty"`
	Hash        string        `json:"hash,omitempty"`
	Fingerprint string        `json:"fingerprint,omitempty"`
	Reasons     []string      `json:"reasons,omitempty"`
	Hints       []string      `json:"hints,omitempty"`
	Note        string        `json:"note,omitempty"`
	// Trigger and capabilities of an activate/rollback/disable change.
	Symbols      []string            `json:"symbols,omitempty"`
	Timeframes   []string            `json:"timeframes,omitempty"`
	Cron         string              `json:"cron,omitempty"`
	Capabilities []script.Capability `json:"capabilities,omitempty"`
	// Slot of the script under change; only signal scripts are limited by symbols. Subs are its subscriptions.
	Slot string   `json:"slot,omitempty"`
	Subs []string `json:"subs,omitempty"`
	// Rule is the proposed rule of a preauth proposal (window is set at approval).
	Rule       *control.ScriptPreAuth `json:"rule,omitempty"`
	ValidHours float64                `json:"valid_hours,omitempty"`
	// Created is the stored rule after approval.
	Created *control.ScriptPreAuth `json:"created,omitempty"`

	idem    string
	apply   func(ctx context.Context) error
	recheck func(ctx context.Context) (string, error)
}

type ScriptProposals struct {
	mu    sync.Mutex
	Items map[string]*ScriptPending
	Now   func() time.Time
}

func (h *Safeguard) scriptProposals() *ScriptProposals {
	return h.Proposals
}

func newScriptPendingID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "sap_" + hex.EncodeToString(b[:])
}

func (p *ScriptProposals) expireLocked() {
	now := p.Now().UnixMilli()
	for id, it := range p.Items {
		if it.Status == "pending" && now >= it.ExpiresMS {
			it.Status = "expired"
		}
		// keep decided items for a while so the Agent/UI can read the outcome
		if it.Status != "pending" && now-it.ExpiresMS > int64(time.Hour/time.Millisecond) {
			delete(p.Items, id)
		}
	}
}

// request is what an idempotency key stands for: the parameters of a pending item. The client name of
// the proposer is left out, so another session of the same applicant can repeat the request.
func (it *ScriptPending) request() string {
	var rule control.ScriptPreAuth
	if it.Rule != nil {
		rule = *it.Rule
		rule.ProposedBy = ""
	}
	raw, _ := json.Marshal([]any{it.Version, it.Hash, it.Fingerprint, rule, it.ValidHours, it.Note})
	return string(raw)
}

// scriptQuota is what the approval rule of an AI client allows it to file: calls per hour, counted over all
// keys when the rule is shared by them. admit, when set, judges a new item against the open ones. The zero value
// is a person, who has no hourly limit.
type scriptQuota struct {
	calls  int
	shared bool
	admit  func(open []*ScriptPending) error
}

// add stores a new pending item. A request identical to an open one of the same applicant returns that one, so
// repeating it takes no slot; the same idempotency key with other parameters is a conflict.
func (p *ScriptProposals) add(it *ScriptPending, ttl time.Duration, quota scriptQuota) (*ScriptPending, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	now := p.Now().UnixMilli()
	var open, mine, keys, hourMine, hourKeys int
	var waiting []*ScriptPending
	for _, old := range p.Items {
		same := old.Applicant == it.Applicant && old.Account == it.Account
		// Items stay at least an hour after they were filed, so this counts every filing of the past hour.
		if old.CreatedMS > now-time.Hour.Milliseconds() {
			if same {
				hourMine++
			}
			if old.Key != nil && old.Account == it.Account {
				hourKeys++
			}
		}
		if old.Status == "pending" || old.Status == "deciding" {
			waiting = append(waiting, old)
		}
		if old.Status != "pending" {
			continue
		}
		open++
		if same {
			mine++
		}
		if old.Key != nil {
			keys++
		}
		if !same || old.Kind != it.Kind || old.Script != it.Script {
			continue
		}
		if it.idem != "" && old.idem == it.idem {
			if old.request() != it.request() {
				return nil, errScriptPendingKeyReused
			}
			return old, nil
		}
		if old.request() == it.request() {
			return old, nil
		}
	}
	perApplicant := scriptPendingPerApplicant
	if quota.calls > 0 {
		calls := quota.calls
		if quota.shared {
			if hourKeys >= calls {
				return nil, errScriptPendingLimit
			}
			calls, _ = approval.SharedLimits(calls, 0)
		}
		if hourMine >= calls {
			return nil, errScriptPendingLimit
		}
		_, perApplicant = approval.SharedLimits(0, scriptPendingPerApplicant)
		if it.Key != nil && keys >= scriptPendingAllKeys {
			perApplicant = 0
		}
	}
	if open >= scriptPendingMax || mine >= perApplicant {
		return nil, errScriptPendingFull
	}
	if quota.admit != nil {
		if err := quota.admit(waiting); err != nil {
			return nil, err
		}
	}
	it.ID, it.Status, it.CreatedMS, it.ExpiresMS = newScriptPendingID(), "pending", now, now+ttl.Milliseconds()
	p.Items[it.ID] = it
	return it, nil
}

func (p *ScriptProposals) get(id string) (*ScriptPending, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	it, ok := p.Items[id]
	return it, ok
}

// list returns snapshots (newest first) for account.
func (p *ScriptProposals) list(account string) []ScriptPending {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	var out []ScriptPending
	for _, it := range p.Items {
		if it.Account == account {
			out = append(out, *it)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedMS > out[j].CreatedMS })
	return out
}

func (p *ScriptProposals) snapshot(id string) ScriptPending {
	p.mu.Lock()
	defer p.mu.Unlock()
	if it, ok := p.Items[id]; ok {
		return *it
	}
	return ScriptPending{}
}

// decide moves a pending item to a final state under the lock and returns it
// for the caller to execute. Only one caller wins; the others get a conflict.
func (p *ScriptProposals) claim(id, account, by string) (*ScriptPending, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	it, ok := p.Items[id]
	if !ok || it.Account != account {
		return nil, errScriptPendingNotFound
	}
	if it.Status != "pending" {
		return nil, errScriptPendingConflict
	}
	it.Status, it.DecidedBy, it.DecidedMS = "deciding", by, p.Now().UnixMilli()
	return it, nil
}

func (p *ScriptProposals) finish(id, status, reason string, created *control.ScriptPreAuth) ScriptPending {
	p.mu.Lock()
	defer p.mu.Unlock()
	it := p.Items[id]
	it.Status, it.Reason, it.Created = status, reason, created
	return *it
}

var (
	errScriptPendingNotFound  = errors.New("script approval not found")
	errScriptPendingConflict  = errors.New("script approval is not pending")
	errScriptPendingKeyReused = errors.New("key already used with different parameters")
	errScriptPendingFull      = errors.New("too many pending script approvals; ask the operator to decide them first")
	errScriptPendingLimit     = errors.New("hourly limit of script requests reached (max_calls of the approval rule)")
)

// scriptPendingError maps a refused pending item to the tool error of the Agent entries.
func scriptPendingError(err error) error {
	var refused *mcp.ToolError
	if errors.As(err, &refused) {
		return refused
	}
	if errors.Is(err, errScriptPendingKeyReused) {
		return &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: err.Error()}
	}
	if errors.Is(err, errScriptPendingLimit) {
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "limit", Reason: err.Error()}
	}
	return common.LiveToolError("confirmation", "approval", err.Error())
}

// agentScriptQuota refuses a script request of an AI client that no approval rule allows.
func (h *Safeguard) agentScriptQuota(applicant, account string, req approval.ScriptRequest) (scriptQuota, *config.LiveMCPApprovalRule, string) {
	rule, why := h.agentScriptRule(applicant, account, req)
	if rule == nil {
		return scriptQuota{}, nil, why
	}
	return scriptQuota{calls: rule.MaxCalls, shared: rule.Principal == config.PairedKeysPrincipal}, rule, ""
}

func notAllowed(why string) error {
	return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "action", Reason: why}
}

// scriptRequest is what approving it would allow, to be judged against the rule of the key.
func (it *ScriptPending) scriptRequest() approval.ScriptRequest {
	if it.Rule != nil {
		return approval.ScriptRequest{Action: config.ActionScriptPreAuth, Symbols: it.Rule.Symbols, Carrier: it.Rule.Carrier,
			MaxCost: it.Rule.MaxCost, DailyNotional: it.Rule.DailyMaxNotional}
	}
	return approval.ScriptRequest{Action: config.ActionScriptChange, Symbols: it.Symbols, Kind: it.Kind, Name: it.Script,
		Slot: it.Slot, Subs: it.Subs}
}

// requestKey describes the paired key behind the caller, or nil.
func (h *Safeguard) requestKey(identity op.Principal) *approval.Key {
	if identity.KeyID == "" {
		return nil
	}
	if key, ok := h.pairedKey(identity.KeyID, identity.Account); ok {
		return &key.Key
	}
	// Still shown as a key: its creator cannot be vouched for any more, so approving it is refused.
	return &approval.Key{ID: identity.KeyID}
}

// liveScriptApprover turns confirmation-required script changes into pending
// operator approvals decided on the dashboard's AI safety page. An Agent can never decide.
type liveScriptApprover struct{ h *Safeguard }

func (a liveScriptApprover) Request(ctx context.Context, req scriptmcp.ApprovalRequest) (map[string]any, error) {
	identity, err := access.McpIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if req.Apply == nil || req.Recheck == nil {
		return nil, common.LiveToolError("confirmation", "approval", "this operation cannot be deferred to an operator")
	}
	it := &ScriptPending{
		Kind: req.Kind, Account: identity.Account, Applicant: identity.User, Actor: identity.Actor, Key: a.h.requestKey(identity),
		Script: req.Name, Version: req.Version, Hash: req.Hash, Fingerprint: req.Fingerprint,
		Reasons: req.Reasons, Hints: req.Hints, Symbols: req.Symbols, Timeframes: req.Timeframes, Cron: req.Cron,
		Capabilities: req.Capabilities, Slot: string(req.Slot), Subs: req.Subs,
		idem: req.Idempotency, apply: req.Apply, recheck: req.Recheck,
	}
	if err := validTriggers(req); err != nil {
		return nil, err
	}
	quota, _, why := a.h.agentScriptQuota(identity.User, identity.Account, it.scriptRequest())
	if why != "" {
		return nil, notAllowed(why)
	}
	got, err := a.h.scriptProposals().add(it, scriptProposalTTL, quota)
	if err != nil {
		return nil, scriptPendingError(err)
	}
	snap := a.h.scriptProposals().snapshot(got.ID)
	if got == it {
		control.NotifyApproval(a.h.Deps.Notifications, "script_"+req.Kind+"_requested", identity.Account,
			fmt.Sprintf("%s script %s v%d by %s needs approval (id=%s)", req.Kind, req.Name, req.Version, identity.User, got.ID),
			map[string]any{"approval_id": got.ID, "script": req.Name, "applicant": identity.User})
	}
	return a.h.pendingView(ctx, snap), nil
}

const pendingAgentNote = "Only a human administrator can approve this in the dashboard (password required). You cannot approve it; wait, then re-read the script state. Do not retry with a new idempotency key."

func (h *Safeguard) pendingView(ctx context.Context, it ScriptPending) map[string]any {
	link, note := h.dashboardLink(ctx, scriptApprovalPath(it.ID))
	view := map[string]any{
		"approval_id": it.ID, "approval_url": link, "status": it.Status,
		"expires_at_ms": it.ExpiresMS, "kind": it.Kind,
		"approve_path": "/api/bot/script_approvals/approve",
		"agent_note":   pendingAgentNote,
	}
	if note != "" {
		view["approval_url_note"] = note
	}
	return view
}

// scriptApprovalPath is the dashboard page that lists the script proposals waiting for a decision.
func scriptApprovalPath(id string) string { return "/dash/ai/safety?id=" + id }

type proposePreAuthIn struct {
	Script           string   `json:"script" validate:"required" jsonschema:"Stored script name"`
	Hash             string   `json:"hash,omitempty" jsonschema:"Exact program hash the rule binds to; omitted binds to the latest stored version"`
	Carrier          string   `json:"carrier,omitempty" jsonschema:"Strategy that carries the orders (js:<name> for strategy scripts); omitted allows any"`
	Symbols          []string `json:"symbols" jsonschema:"Whitelisted symbols, no wildcards"`
	MaxCost          float64  `json:"max_cost" jsonschema:"Maximum notional of ONE entry in quote currency"`
	DailyMaxNotional float64  `json:"daily_max_notional" jsonschema:"Maximum total entry notional per UTC day"`
	DailyMaxCount    int      `json:"daily_max_count" jsonschema:"Maximum entries per UTC day"`
	ReduceOnly       bool     `json:"reduce_only,omitempty" jsonschema:"Allow exits only"`
	ValidHours       float64  `json:"valid_hours" validate:"gt=0,lte=168" jsonschema:"Validity after approval in hours, at most 168 (7 days)"`
	Reason           string   `json:"reason,omitempty" jsonschema:"Why the script should trade, shown to the operator"`
	IdempotencyKey   string   `json:"idempotency_key" validate:"required,max=128"`
}

type preAuthProposalSummary struct {
	Script           string   `json:"script"`
	Version          int      `json:"version"`
	Hash             string   `json:"hash"`
	Account          string   `json:"account"`
	Carrier          string   `json:"carrier"`
	Symbols          []string `json:"symbols"`
	MaxCost          float64  `json:"max_cost"`
	DailyMaxNotional float64  `json:"daily_max_notional"`
	DailyMaxCount    int      `json:"daily_max_count"`
	ReduceOnly       bool     `json:"reduce_only"`
	ValidHours       float64  `json:"valid_hours"`
}

type preAuthProposal struct {
	ApprovalID  string                 `json:"approval_id"`
	ApprovalURL string                 `json:"approval_url"`
	URLNote     string                 `json:"approval_url_note,omitempty"`
	Status      string                 `json:"status"`
	ExpiresAtMS int64                  `json:"expires_at_ms"`
	Kind        string                 `json:"kind"`
	ApprovePath string                 `json:"approve_path"`
	AgentNote   string                 `json:"agent_note"`
	Summary     preAuthProposalSummary `json:"summary"`
	TellUser    string                 `json:"tell_user"`
}

type preAuthListIn struct {
	Script          string `json:"script,omitempty"`
	IncludeInactive bool   `json:"include_inactive,omitempty"`
}

type pendingBrief struct {
	ApprovalID  string                 `json:"approval_id"`
	Kind        string                 `json:"kind"`
	Script      string                 `json:"script"`
	Hash        string                 `json:"hash"`
	Applicant   string                 `json:"applicant"`
	ExpiresAtMS int64                  `json:"expires_at_ms"`
	Rule        *control.ScriptPreAuth `json:"rule"`
	ValidHours  float64                `json:"valid_hours"`
}

type preAuthListOut struct {
	Rules   []control.ScriptPreAuth `json:"rules"`
	Pending []pendingBrief          `json:"pending"`
	Paused  string                  `json:"paused"`
}

func (h *Safeguard) scriptGuard() (*control.ScriptPreAuthGuard, error) {
	g := control.ScriptPreAuthOf(h.Deps.Trading)
	if g == nil {
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "availability", Field: "script_preauth",
			Reason: "script pre-authorization is not available on this node"}
	}
	return g, nil
}

// scriptPreAuthAgentOps are the Agent tools: propose, list and revoke. There is deliberately no tool that
// creates a rule or approves a proposal. Proposals are approval requests the gateway may forward.
func (h *Safeguard) scriptPreAuthAgentOps() []op.Op {
	return []op.Op{
		op.Operation[*Safeguard, proposePreAuthIn, preAuthProposal]{
			Meta: op.Meta{Name: "propose_script_preauth",
				Summary: "Propose a pre-authorization rule that lets ONE script version trade on the real account within hard limits. It only creates a pending proposal; a human administrator must approve it in the dashboard (password). After calling, tell the user the script, hash, symbols, per-order and daily limits and validity, ask them to approve, and wait. You cannot approve or create rules yourself",
				Level:   op.Edit, Exposure: writeExposure},
			Handle: h.proposeScriptPreAuth,
		}.Bind(h),
		op.Operation[*Safeguard, preAuthListIn, preAuthListOut]{
			Meta: op.Meta{Name: "list_script_preauth", Summary: "List script pre-authorization rules of this account with today's usage and pending proposals",
				Level: op.Read, Idempotent: true},
			Handle: h.listScriptPreAuth,
		}.Bind(h),
		op.Operation[*Safeguard, scriptRuleIDIn, control.ScriptPreAuth]{
			Meta:   op.Meta{Name: "revoke_script_preauth", Summary: "Revoke a pre-authorization rule immediately (lowers privileges; a key may revoke only rules it proposed)", Level: op.Operate},
			Handle: h.revokeScriptPreAuth,
		}.Bind(h),
	}
}

func (h *Safeguard) registerScriptPreAuthTools(r *mcp.Registry) {
	op.MCP(r, op.WithAccount(h.scriptPreAuthAgentOps()...)...)
}

func (h *Safeguard) proposeScriptPreAuth(ctx context.Context, _ *Safeguard, a proposePreAuthIn) (preAuthProposal, error) {
	identity, err := access.McpIdentity(ctx)
	if err != nil {
		return preAuthProposal{}, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return preAuthProposal{}, err
	}
	if h.ApprovalDryRun() {
		return preAuthProposal{}, common.LiveToolError("validation", "account", "this is a paper/dry_run account: scripts trade without pre-authorization")
	}
	if h.Deps.Kill.Tripped() {
		return preAuthProposal{}, common.LiveToolError("authorization", "kill_switch", "the kill switch is tripped; only a human admin can reset it")
	}
	if strings.TrimSpace(a.IdempotencyKey) == "" {
		return preAuthProposal{}, common.LiveToolError("validation", "idempotency_key", "provide a key up to 128 bytes")
	}
	env := h.ScriptEnv()
	if env == nil || env.Store == nil {
		return preAuthProposal{}, common.LiveToolError("availability", "script", "the script engine is not configured on this node")
	}
	hist, herr := env.Store.History(ctx, a.Script)
	if herr != nil || len(hist) == 0 {
		return preAuthProposal{}, common.LiveToolError("validation", "script", "unknown script "+a.Script)
	}
	hash := strings.TrimSpace(a.Hash)
	if hash == "" && isAgent(identity.User) {
		return preAuthProposal{}, common.LiveToolError("validation", "hash", "name the exact program hash (see get_script_history): an AI client cannot bind to the latest version")
	}
	if hash == "" {
		hash = hist[len(hist)-1].Hash
	}
	ver := 0
	for _, v := range hist {
		if v.Hash == hash {
			ver = v.Version
		}
	}
	if ver == 0 {
		return preAuthProposal{}, common.LiveToolError("validation", "hash", "no stored version of "+a.Script+" has this program hash (see get_script_history)")
	}
	rule := control.ScriptPreAuth{
		Script: a.Script, Hash: hash, Account: identity.Account, Carrier: a.Carrier, Symbols: a.Symbols,
		MaxCost: a.MaxCost, DailyMaxNotional: a.DailyMaxNotional, DailyMaxCount: a.DailyMaxCount, ReduceOnly: a.ReduceOnly,
		ProposedBy: identity.Actor,
	}
	// Validate with a provisional window so mistakes surface now.
	probe := rule
	probe.ValidFromMS = time.Now().UnixMilli()
	probe.ValidUntilMS = probe.ValidFromMS + int64(a.ValidHours*float64(time.Hour/time.Millisecond))
	if verr := g.ValidateNew(&probe); verr != nil {
		return preAuthProposal{}, common.LiveToolError("validation", "rule", verr.Error())
	}
	rule.Symbols = probe.Symbols
	item := &ScriptPending{
		Kind: "preauth", Account: identity.Account, Applicant: identity.User, Actor: identity.Actor, Key: h.requestKey(identity),
		Script: a.Script, Version: ver, Hash: hash, Rule: &rule, ValidHours: a.ValidHours,
		Note: truncateRunes(mcp.PlainText(a.Reason), 300), idem: a.IdempotencyKey,
	}
	quota, limit, why := h.agentScriptQuota(identity.User, identity.Account, item.scriptRequest())
	if why != "" {
		return preAuthProposal{}, notAllowed(why)
	}
	if limit != nil {
		if end := ruleEnd(limit); !end.IsZero() && probe.ValidUntilMS > end.UnixMilli() {
			return preAuthProposal{}, notAllowed("valid_hours would outlive the approval rule, which expires at " + end.UTC().Format(time.RFC3339))
		}
		quota.admit = func(open []*ScriptPending) error {
			if why := h.preauthBudget(limit, identity.User, identity.Account, rule, open); why != "" {
				return notAllowed(why)
			}
			return nil
		}
	}
	it, err := h.scriptProposals().add(item, scriptProposalTTL, quota)
	if err != nil {
		return preAuthProposal{}, scriptPendingError(err)
	}
	snap := h.scriptProposals().snapshot(it.ID)
	// A repeat of an open proposal was announced already.
	if it == item {
		control.NotifyApproval(h.Deps.Notifications, "script_preauth_proposed", identity.Account,
			fmt.Sprintf("script_preauth proposal id=%s script=%s hash=%s symbols=%s max_cost=%g daily=%g/%d hours=%g by %s",
				snap.ID, a.Script, shortHash(hash), strings.Join(rule.Symbols, ","), a.MaxCost, a.DailyMaxNotional, a.DailyMaxCount, a.ValidHours, identity.User),
			map[string]any{"approval_id": snap.ID, "script": a.Script, "applicant": identity.User})
	}
	link, note := h.dashboardLink(ctx, scriptApprovalPath(snap.ID))
	return preAuthProposal{ApprovalID: snap.ID, ApprovalURL: link, URLNote: note, Status: "pending_human_approval",
		ExpiresAtMS: snap.ExpiresMS, Kind: snap.Kind, ApprovePath: "/api/bot/script_approvals/approve", AgentNote: pendingAgentNote,
		Summary: preAuthProposalSummary{Script: a.Script, Version: ver, Hash: hash, Account: identity.Account, Carrier: a.Carrier,
			Symbols: rule.Symbols, MaxCost: a.MaxCost, DailyMaxNotional: a.DailyMaxNotional, DailyMaxCount: a.DailyMaxCount,
			ReduceOnly: a.ReduceOnly, ValidHours: a.ValidHours},
		TellUser: "Repeat these limits to the user and ask a human administrator to approve proposal " + snap.ID +
			" in the dashboard (Script approvals). Nothing trades until then, and a changed script hash invalidates the rule."}, nil
}

func (h *Safeguard) listScriptPreAuth(ctx context.Context, _ *Safeguard, a preAuthListIn) (preAuthListOut, error) {
	identity, err := access.McpIdentity(ctx)
	if err != nil {
		return preAuthListOut{}, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return preAuthListOut{}, err
	}
	rules, lerr := g.List(identity.Account, a.Script, a.IncludeInactive)
	if lerr != nil {
		return preAuthListOut{}, common.LiveToolError("storage", "script_preauth", "cannot read rules")
	}
	if rules == nil {
		rules = []control.ScriptPreAuth{}
	}
	pending := []pendingBrief{}
	for _, it := range h.scriptProposals().list(identity.Account) {
		if it.Status == "pending" && (a.Script == "" || it.Script == a.Script) {
			pending = append(pending, pendingBrief{ApprovalID: it.ID, Kind: it.Kind, Script: it.Script, Hash: it.Hash,
				Applicant: it.Applicant, ExpiresAtMS: it.ExpiresMS, Rule: it.Rule, ValidHours: it.ValidHours})
		}
	}
	return preAuthListOut{Rules: rules, Pending: pending, Paused: g.Paused()}, nil
}

func (h *Safeguard) revokeScriptPreAuth(ctx context.Context, _ *Safeguard, a scriptRuleIDIn) (control.ScriptPreAuth, error) {
	identity, err := access.McpIdentity(ctx)
	if err != nil {
		return control.ScriptPreAuth{}, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return control.ScriptPreAuth{}, err
	}
	rule, gerr := g.Get(a.ID)
	if gerr != nil || rule.Account != identity.Account {
		return control.ScriptPreAuth{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "validation", Field: "id", Reason: "unknown rule"}
	}
	if identity.KeyID != "" && proposer(rule.ProposedBy) != identity.User {
		return control.ScriptPreAuth{}, notAllowed("an AI client key revokes only the rules it proposed; a person can revoke this one in the dashboard")
	}
	out, rerr := g.Revoke(a.ID, identity.Actor)
	if rerr != nil {
		return control.ScriptPreAuth{}, common.LiveToolError("storage", "script_preauth", "cannot revoke rule")
	}
	h.recordScriptControl(control.RemoteSourceMCP, identity.Account, identity.Actor, "script_preauth_revoked", out.ID)
	control.NotifyApproval(h.Deps.Notifications, "script_preauth_revoked", identity.Account, "script_preauth "+out.ID+" revoked by "+identity.Actor,
		map[string]any{"script": out.Script})
	return out, nil
}

func (h *Safeguard) recordScriptControl(source, account, actor, action, status string) {
	if h.Remote != nil {
		h.Remote.RecordControlEvent(source, account, actor, action, status)
	}
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

func truncateRunes(s string, n int) string {
	if r := []rune(strings.TrimSpace(s)); len(r) > n {
		return string(r[:n])
	}
	return strings.TrimSpace(s)
}
