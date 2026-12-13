package live

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/scriptmcp"
)

// Script pre-authorization on the live node. Only a human administrator can
// create a rule (POST /script_preauth, password re-entered) or approve a
// proposal; an Agent can propose, list and revoke (revoking lowers privileges).
// Operations that need operator confirmation (activating a trade script, ...)
// become pending script approvals that the same human endpoints decide.

// scriptProposalTTL is how long a proposal or approval waits for a human.
var scriptProposalTTL = 10 * time.Minute

const (
	scriptPendingMax     = 20
	scriptMaxProposeHour = 7 * 24
)

// scriptPending is one operation waiting for a human (a rule proposal or a
// confirmation-required script change). Pending items live in memory only: a
// restart discards them and the Agent has to ask again.
type scriptPending struct {
	ID          string   `json:"id"`
	Kind        string   `json:"kind"` // preauth|activate|rollback|disable
	Status      string   `json:"status"`
	Account     string   `json:"account"`
	Applicant   string   `json:"applicant"`
	Actor       string   `json:"actor"`
	CreatedMS   int64    `json:"created_at_ms"`
	ExpiresMS   int64    `json:"expires_at_ms"`
	DecidedBy   string   `json:"decided_by,omitempty"`
	DecidedMS   int64    `json:"decided_at_ms,omitempty"`
	Reason      string   `json:"reason,omitempty"`
	Script      string   `json:"script"`
	Version     int      `json:"version,omitempty"`
	Hash        string   `json:"hash,omitempty"`
	Fingerprint string   `json:"fingerprint,omitempty"`
	Reasons     []string `json:"reasons,omitempty"`
	Hints       []string `json:"hints,omitempty"`
	Note        string   `json:"note,omitempty"`
	// Rule is the proposed rule of a preauth proposal (window is set at approval).
	Rule       *control.ScriptPreAuth `json:"rule,omitempty"`
	ValidHours float64                `json:"valid_hours,omitempty"`
	// Created is the stored rule after approval.
	Created *control.ScriptPreAuth `json:"created,omitempty"`

	idem    string
	apply   func(ctx context.Context) error
	recheck func(ctx context.Context) (string, error)
}

type scriptProposals struct {
	mu    sync.Mutex
	items map[string]*scriptPending
	now   func() time.Time
}

func (h *apiHandlers) scriptProposals() *scriptProposals {
	return h.proposals
}

func newScriptPendingID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "sap_" + hex.EncodeToString(b[:])
}

func (p *scriptProposals) expireLocked() {
	now := p.now().UnixMilli()
	for id, it := range p.items {
		if it.Status == "pending" && now >= it.ExpiresMS {
			it.Status = "expired"
		}
		// keep decided items for a while so the Agent/UI can read the outcome
		if it.Status != "pending" && now-it.ExpiresMS > int64(time.Hour/time.Millisecond) {
			delete(p.items, id)
		}
	}
}

// add stores a new pending item; an identical open request of the same
// applicant (same kind, script and idempotency key) returns the existing one.
func (p *scriptProposals) add(it *scriptPending, ttl time.Duration) (*scriptPending, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	open := 0
	for _, old := range p.items {
		if old.Status != "pending" {
			continue
		}
		open++
		if it.idem != "" && old.idem == it.idem && old.Applicant == it.Applicant && old.Kind == it.Kind && old.Script == it.Script {
			return old, nil
		}
	}
	if open >= scriptPendingMax {
		return nil, errors.New("too many pending script approvals; ask the operator to decide them first")
	}
	now := p.now().UnixMilli()
	it.ID, it.Status, it.CreatedMS, it.ExpiresMS = newScriptPendingID(), "pending", now, now+ttl.Milliseconds()
	p.items[it.ID] = it
	return it, nil
}

func (p *scriptProposals) get(id string) (*scriptPending, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	it, ok := p.items[id]
	return it, ok
}

// list returns snapshots (newest first) for account.
func (p *scriptProposals) list(account string) []scriptPending {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	var out []scriptPending
	for _, it := range p.items {
		if it.Account == account {
			out = append(out, *it)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedMS > out[j].CreatedMS })
	return out
}

func (p *scriptProposals) snapshot(id string) scriptPending {
	p.mu.Lock()
	defer p.mu.Unlock()
	if it, ok := p.items[id]; ok {
		return *it
	}
	return scriptPending{}
}

// decide moves a pending item to a final state under the lock and returns it
// for the caller to execute. Only one caller wins; the others get a conflict.
func (p *scriptProposals) claim(id, account, by string) (*scriptPending, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expireLocked()
	it, ok := p.items[id]
	if !ok || it.Account != account {
		return nil, errScriptPendingNotFound
	}
	if it.Status != "pending" {
		return nil, errScriptPendingConflict
	}
	it.Status, it.DecidedBy, it.DecidedMS = "deciding", by, p.now().UnixMilli()
	return it, nil
}

func (p *scriptProposals) finish(id, status, reason string, created *control.ScriptPreAuth) scriptPending {
	p.mu.Lock()
	defer p.mu.Unlock()
	it := p.items[id]
	it.Status, it.Reason, it.Created = status, reason, created
	return *it
}

var (
	errScriptPendingNotFound = errors.New("script approval not found")
	errScriptPendingConflict = errors.New("script approval is not pending")
)

// ---- scriptmcp.Approver ----

// liveScriptApprover turns confirmation-required script changes into pending
// operator approvals decided on /script_approvals. An Agent can never decide.
type liveScriptApprover struct{ h *apiHandlers }

func (a liveScriptApprover) Request(ctx context.Context, req scriptmcp.ApprovalRequest) (map[string]any, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if req.Apply == nil || req.Recheck == nil {
		return nil, liveToolError("confirmation", "approval", "this operation cannot be deferred to an operator")
	}
	it := &scriptPending{
		Kind: req.Kind, Account: identity.Account, Applicant: identity.User, Actor: identity.Actor,
		Script: req.Name, Version: req.Version, Hash: req.Hash, Fingerprint: req.Fingerprint,
		Reasons: req.Reasons, Hints: req.Hints, idem: req.Idempotency, apply: req.Apply, recheck: req.Recheck,
	}
	got, err := a.h.scriptProposals().add(it, scriptProposalTTL)
	if err != nil {
		return nil, liveToolError("confirmation", "approval", err.Error())
	}
	snap := a.h.scriptProposals().snapshot(got.ID)
	if got == it {
		control.NotifyApproval(a.h.deps.Notifications, "script_"+req.Kind+"_requested", identity.Account,
			fmt.Sprintf("%s script %s v%d by %s needs approval (id=%s)", req.Kind, req.Name, req.Version, identity.User, got.ID),
			map[string]any{"approval_id": got.ID, "script": req.Name, "applicant": identity.User})
	}
	return pendingView(snap), nil
}

const pendingAgentNote = "Only a human administrator can approve this in the dashboard (password required). You cannot approve it; wait, then re-read the script state. Do not retry with a new idempotency key."

func pendingView(it scriptPending) map[string]any {
	return map[string]any{
		"approval_id": it.ID, "approval_url": "/script_approvals?id=" + it.ID, "status": it.Status,
		"expires_at_ms": it.ExpiresMS, "kind": it.Kind,
		"approve_path": "/api/bot/script_approvals/approve",
		"agent_note":   pendingAgentNote,
	}
}

// ---- MCP tools ----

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

func (h *apiHandlers) scriptGuard() (*control.ScriptPreAuthGuard, error) {
	g := control.ScriptPreAuthOf(h.deps.Trading)
	if g == nil {
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "availability", Field: "script_preauth",
			Reason: "script pre-authorization is not available on this node"}
	}
	return g, nil
}

// scriptPreAuthAgentOps are the Agent tools: propose, list and revoke. There is deliberately no tool that
// creates a rule or approves a proposal. Proposals are approval requests the gateway may forward.
func (h *apiHandlers) scriptPreAuthAgentOps() []op.Op {
	return []op.Op{
		op.Operation[*apiHandlers, proposePreAuthIn, preAuthProposal]{
			Meta: op.Meta{Name: "propose_script_preauth",
				Summary: "Propose a pre-authorization rule that lets ONE script version trade on the real account within hard limits. It only creates a pending proposal; a human administrator must approve it in the dashboard (password). After calling, tell the user the script, hash, symbols, per-order and daily limits and validity, ask them to approve, and wait. You cannot approve or create rules yourself",
				Level:   op.Edit, Exposure: writeExposure},
			Handle: h.proposeScriptPreAuth,
		}.Bind(h),
		op.Operation[*apiHandlers, preAuthListIn, preAuthListOut]{
			Meta: op.Meta{Name: "list_script_preauth", Summary: "List script pre-authorization rules of this account with today's usage and pending proposals",
				Level: op.Read, Idempotent: true},
			Handle: h.listScriptPreAuth,
		}.Bind(h),
		op.Operation[*apiHandlers, scriptRuleIDIn, control.ScriptPreAuth]{
			Meta:   op.Meta{Name: "revoke_script_preauth", Summary: "Revoke a pre-authorization rule immediately (lowers privileges; allowed for Agents)", Level: op.Operate},
			Handle: h.revokeScriptPreAuth,
		}.Bind(h),
	}
}

func (h *apiHandlers) registerScriptPreAuthTools(r *mcp.Registry) {
	op.MCP(r, op.WithAccount(h.scriptPreAuthAgentOps()...)...)
}

func (h *apiHandlers) proposeScriptPreAuth(ctx context.Context, _ *apiHandlers, a proposePreAuthIn) (preAuthProposal, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return preAuthProposal{}, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return preAuthProposal{}, err
	}
	if h.approvalDryRun() {
		return preAuthProposal{}, liveToolError("validation", "account", "this is a paper/dry_run account: scripts trade without pre-authorization")
	}
	if core.KillSwitchTripped() {
		return preAuthProposal{}, liveToolError("authorization", "kill_switch", "the kill switch is tripped; only a human admin can reset it")
	}
	if strings.TrimSpace(a.IdempotencyKey) == "" {
		return preAuthProposal{}, liveToolError("validation", "idempotency_key", "provide a key up to 128 bytes")
	}
	env := h.scriptEnv()
	if env == nil || env.Store == nil {
		return preAuthProposal{}, liveToolError("availability", "script", "the script engine is not configured on this node")
	}
	hist, herr := env.Store.History(ctx, a.Script)
	if herr != nil || len(hist) == 0 {
		return preAuthProposal{}, liveToolError("validation", "script", "unknown script "+a.Script)
	}
	hash := strings.TrimSpace(a.Hash)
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
		return preAuthProposal{}, liveToolError("validation", "hash", "no stored version of "+a.Script+" has this program hash (see get_script_history)")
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
		return preAuthProposal{}, liveToolError("validation", "rule", verr.Error())
	}
	rule.Symbols = probe.Symbols
	it, err := h.scriptProposals().add(&scriptPending{
		Kind: "preauth", Account: identity.Account, Applicant: identity.User, Actor: identity.Actor,
		Script: a.Script, Version: ver, Hash: hash, Rule: &rule, ValidHours: a.ValidHours,
		Note: truncateRunes(a.Reason, 300), idem: a.IdempotencyKey,
	}, scriptProposalTTL)
	if err != nil {
		return preAuthProposal{}, liveToolError("confirmation", "approval", err.Error())
	}
	snap := h.scriptProposals().snapshot(it.ID)
	control.NotifyApproval(h.deps.Notifications, "script_preauth_proposed", identity.Account,
		fmt.Sprintf("script_preauth proposal id=%s script=%s hash=%s symbols=%s max_cost=%g daily=%g/%d hours=%g by %s",
			snap.ID, a.Script, shortHash(hash), strings.Join(rule.Symbols, ","), a.MaxCost, a.DailyMaxNotional, a.DailyMaxCount, a.ValidHours, identity.User),
		map[string]any{"approval_id": snap.ID, "script": a.Script, "applicant": identity.User})
	return preAuthProposal{ApprovalID: snap.ID, ApprovalURL: "/script_approvals?id=" + snap.ID, Status: "pending_human_approval",
		ExpiresAtMS: snap.ExpiresMS, Kind: snap.Kind, ApprovePath: "/api/bot/script_approvals/approve", AgentNote: pendingAgentNote,
		Summary: preAuthProposalSummary{Script: a.Script, Version: ver, Hash: hash, Account: identity.Account, Carrier: a.Carrier,
			Symbols: rule.Symbols, MaxCost: a.MaxCost, DailyMaxNotional: a.DailyMaxNotional, DailyMaxCount: a.DailyMaxCount,
			ReduceOnly: a.ReduceOnly, ValidHours: a.ValidHours},
		TellUser: "Repeat these limits to the user and ask a human administrator to approve proposal " + snap.ID +
			" in the dashboard (Script approvals). Nothing trades until then, and a changed script hash invalidates the rule."}, nil
}

func (h *apiHandlers) listScriptPreAuth(ctx context.Context, _ *apiHandlers, a preAuthListIn) (preAuthListOut, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return preAuthListOut{}, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return preAuthListOut{}, err
	}
	rules, lerr := g.List(identity.Account, a.Script, a.IncludeInactive)
	if lerr != nil {
		return preAuthListOut{}, liveToolError("storage", "script_preauth", "cannot read rules")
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

func (h *apiHandlers) revokeScriptPreAuth(ctx context.Context, _ *apiHandlers, a scriptRuleIDIn) (control.ScriptPreAuth, error) {
	identity, err := mcpIdentity(ctx)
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
	out, rerr := g.Revoke(a.ID, identity.Actor)
	if rerr != nil {
		return control.ScriptPreAuth{}, liveToolError("storage", "script_preauth", "cannot revoke rule")
	}
	h.recordScriptControl(identity.Account, identity.Actor, "script_preauth_revoked", out.ID)
	control.NotifyApproval(h.deps.Notifications, "script_preauth_revoked", identity.Account, "script_preauth "+out.ID+" revoked by "+identity.Actor,
		map[string]any{"script": out.Script})
	return out, nil
}

func (h *apiHandlers) recordScriptControl(account, actor, action, status string) {
	if h.remote != nil {
		h.remote.RecordControlEvent(account, actor, action, status)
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
