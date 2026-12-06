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

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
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
	Rule       *biz.ScriptPreAuth `json:"rule,omitempty"`
	ValidHours float64            `json:"valid_hours,omitempty"`
	// Created is the stored rule after approval.
	Created *biz.ScriptPreAuth `json:"created,omitempty"`

	idem    string
	apply   func(ctx context.Context) error
	recheck func(ctx context.Context) (string, error)
}

type scriptProposals struct {
	mu    sync.Mutex
	items map[string]*scriptPending
	now   func() time.Time
}

var liveScriptProposals sync.Map // *apiHandlers -> *scriptProposals

func (h *apiHandlers) scriptProposals() *scriptProposals {
	if v, ok := liveScriptProposals.Load(h); ok {
		return v.(*scriptProposals)
	}
	v, _ := liveScriptProposals.LoadOrStore(h, &scriptProposals{items: map[string]*scriptPending{}, now: time.Now})
	return v.(*scriptProposals)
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

func (p *scriptProposals) finish(id, status, reason string, created *biz.ScriptPreAuth) scriptPending {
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
		Kind: req.Kind, Account: identity.account, Applicant: identity.user, Actor: identity.actor,
		Script: req.Name, Version: req.Version, Hash: req.Hash, Fingerprint: req.Fingerprint,
		Reasons: req.Reasons, Hints: req.Hints, idem: req.Idempotency, apply: req.Apply, recheck: req.Recheck,
	}
	got, err := a.h.scriptProposals().add(it, scriptProposalTTL)
	if err != nil {
		return nil, liveToolError("confirmation", "approval", err.Error())
	}
	snap := a.h.scriptProposals().snapshot(got.ID)
	if got == it {
		biz.NotifyApproval("script_"+req.Kind+"_requested", identity.account,
			fmt.Sprintf("%s script %s v%d by %s needs approval (id=%s)", req.Kind, req.Name, req.Version, identity.user, got.ID),
			map[string]any{"approval_id": got.ID, "script": req.Name, "applicant": identity.user})
	}
	return pendingView(snap), nil
}

func pendingView(it scriptPending) map[string]any {
	return map[string]any{
		"approval_id": it.ID, "approval_url": "/script_approvals?id=" + it.ID, "status": it.Status,
		"expires_at_ms": it.ExpiresMS, "kind": it.Kind,
		"approve_path": "/api/bot/script_approvals/" + it.ID + "/approve",
		"agent_note":   "Only a human administrator can approve this in the dashboard (password required). You cannot approve it; wait, then re-read the script state. Do not retry with a new idempotency key.",
	}
}

// ---- MCP tools ----

type proposePreAuthArgs struct {
	Script           string   `json:"script" jsonschema:"Stored script name"`
	Hash             string   `json:"hash,omitempty" jsonschema:"Exact program hash the rule binds to; omitted binds to the latest stored version"`
	Carrier          string   `json:"carrier,omitempty" jsonschema:"Strategy that carries the orders (js:<name> for strategy scripts); omitted allows any"`
	Symbols          []string `json:"symbols" jsonschema:"Whitelisted symbols, no wildcards"`
	MaxCost          float64  `json:"max_cost" jsonschema:"Maximum notional of ONE entry in quote currency"`
	DailyMaxNotional float64  `json:"daily_max_notional" jsonschema:"Maximum total entry notional per UTC day"`
	DailyMaxCount    int      `json:"daily_max_count" jsonschema:"Maximum entries per UTC day"`
	ReduceOnly       bool     `json:"reduce_only,omitempty" jsonschema:"Allow exits only"`
	ValidHours       float64  `json:"valid_hours" jsonschema:"Validity after approval in hours, at most 168 (7 days)"`
	Reason           string   `json:"reason,omitempty" jsonschema:"Why the script should trade, shown to the operator"`
	IdempotencyKey   string   `json:"idempotency_key"`
}

type preAuthListArgs struct {
	Script          string `json:"script,omitempty"`
	IncludeInactive bool   `json:"include_inactive,omitempty"`
}

type preAuthRevokeArgs struct {
	ID string `json:"id"`
}

func (h *apiHandlers) scriptGuard() (*biz.ScriptPreAuthGuard, error) {
	g := biz.DefaultScriptPreAuth()
	if g == nil {
		return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "availability", Field: "script_preauth",
			Reason: "script pre-authorization is not available on this node"}
	}
	return g, nil
}

// registerScriptPreAuthTools adds propose/list/revoke. There is deliberately
// no tool that creates a rule or approves a proposal.
func (h *apiHandlers) registerScriptPreAuthTools(r *mcp.Registry) {
	mcp.Register(r, "propose_script_preauth",
		"Propose a pre-authorization rule that lets ONE script version trade on the real account within hard limits. It only creates a pending proposal; a human administrator must approve it in the dashboard (password). After calling, tell the user the script, hash, symbols, per-order and daily limits and validity, ask them to approve, and wait. You cannot approve or create rules yourself",
		mcp.Edit, h.proposeScriptPreAuth)
	mcp.Register(r, "list_script_preauth", "List script pre-authorization rules of this account with today's usage and pending proposals", mcp.Read, h.listScriptPreAuth)
	mcp.Register(r, "revoke_script_preauth", "Revoke a pre-authorization rule immediately (lowers privileges; allowed for Agents)", mcp.Operate, h.revokeScriptPreAuth)
}

func (h *apiHandlers) proposeScriptPreAuth(ctx context.Context, a proposePreAuthArgs, _ *mcp.Source) (any, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return nil, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return nil, err
	}
	if h.approvalDryRun() {
		return nil, liveToolError("validation", "account", "this is a paper/dry_run account: scripts trade without pre-authorization")
	}
	if core.KillSwitchTripped() {
		return nil, liveToolError("authorization", "kill_switch", "the kill switch is tripped; only a human admin can reset it")
	}
	if strings.TrimSpace(a.IdempotencyKey) == "" || len(a.IdempotencyKey) > 128 {
		return nil, liveToolError("validation", "idempotency_key", "provide a key up to 128 bytes")
	}
	if a.ValidHours <= 0 || a.ValidHours > scriptMaxProposeHour {
		return nil, liveToolError("validation", "valid_hours", "expected 0 < valid_hours <= 168")
	}
	env := h.scriptEnv()
	if env == nil || env.Store == nil {
		return nil, liveToolError("availability", "script", "the script engine is not configured on this node")
	}
	hist, herr := env.Store.History(ctx, a.Script)
	if herr != nil || len(hist) == 0 {
		return nil, liveToolError("validation", "script", "unknown script "+a.Script)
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
		return nil, liveToolError("validation", "hash", "no stored version of "+a.Script+" has this program hash (see get_script_history)")
	}
	rule := biz.ScriptPreAuth{
		Script: a.Script, Hash: hash, Account: identity.account, Carrier: a.Carrier, Symbols: a.Symbols,
		MaxCost: a.MaxCost, DailyMaxNotional: a.DailyMaxNotional, DailyMaxCount: a.DailyMaxCount, ReduceOnly: a.ReduceOnly,
		ProposedBy: identity.actor,
	}
	// Validate with a provisional window so mistakes surface now.
	probe := rule
	probe.ValidFromMS = time.Now().UnixMilli()
	probe.ValidUntilMS = probe.ValidFromMS + int64(a.ValidHours*float64(time.Hour/time.Millisecond))
	if verr := g.ValidateNew(&probe); verr != nil {
		return nil, liveToolError("validation", "rule", verr.Error())
	}
	rule.Symbols = probe.Symbols
	it, err := h.scriptProposals().add(&scriptPending{
		Kind: "preauth", Account: identity.account, Applicant: identity.user, Actor: identity.actor,
		Script: a.Script, Version: ver, Hash: hash, Rule: &rule, ValidHours: a.ValidHours,
		Note: truncateRunes(a.Reason, 300), idem: a.IdempotencyKey,
	}, scriptProposalTTL)
	if err != nil {
		return nil, liveToolError("confirmation", "approval", err.Error())
	}
	snap := h.scriptProposals().snapshot(it.ID)
	biz.NotifyApproval("script_preauth_proposed", identity.account,
		fmt.Sprintf("script_preauth proposal id=%s script=%s hash=%s symbols=%s max_cost=%g daily=%g/%d hours=%g by %s",
			snap.ID, a.Script, shortHash(hash), strings.Join(rule.Symbols, ","), a.MaxCost, a.DailyMaxNotional, a.DailyMaxCount, a.ValidHours, identity.user),
		map[string]any{"approval_id": snap.ID, "script": a.Script, "applicant": identity.user})
	out := pendingView(snap)
	out["status"] = "pending_human_approval"
	out["summary"] = map[string]any{"script": a.Script, "version": ver, "hash": hash, "account": identity.account, "carrier": a.Carrier,
		"symbols": rule.Symbols, "max_cost": a.MaxCost, "daily_max_notional": a.DailyMaxNotional, "daily_max_count": a.DailyMaxCount,
		"reduce_only": a.ReduceOnly, "valid_hours": a.ValidHours}
	out["tell_user"] = "Repeat these limits to the user and ask a human administrator to approve proposal " + snap.ID +
		" in the dashboard (Script approvals). Nothing trades until then, and a changed script hash invalidates the rule."
	return out, nil
}

func (h *apiHandlers) listScriptPreAuth(ctx context.Context, a preAuthListArgs, _ *mcp.Source) (any, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return nil, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return nil, err
	}
	rules, lerr := g.List(identity.account, a.Script, a.IncludeInactive)
	if lerr != nil {
		return nil, liveToolError("storage", "script_preauth", "cannot read rules")
	}
	if rules == nil {
		rules = []biz.ScriptPreAuth{}
	}
	var pending []map[string]any
	for _, it := range h.scriptProposals().list(identity.account) {
		if it.Status == "pending" && (a.Script == "" || it.Script == a.Script) {
			pending = append(pending, scriptPendingBrief(it))
		}
	}
	return map[string]any{"rules": rules, "pending": pending, "paused": g.Paused()}, nil
}

func scriptPendingBrief(it scriptPending) map[string]any {
	return map[string]any{"approval_id": it.ID, "kind": it.Kind, "script": it.Script, "hash": it.Hash, "applicant": it.Applicant,
		"expires_at_ms": it.ExpiresMS, "rule": it.Rule, "valid_hours": it.ValidHours}
}

func (h *apiHandlers) revokeScriptPreAuth(ctx context.Context, a preAuthRevokeArgs, _ *mcp.Source) (any, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return nil, err
	}
	g, err := h.scriptGuard()
	if err != nil {
		return nil, err
	}
	rule, gerr := g.Get(a.ID)
	if gerr != nil || rule.Account != identity.account {
		return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "validation", Field: "id", Reason: "unknown rule"}
	}
	out, rerr := g.Revoke(a.ID, identity.actor)
	if rerr != nil {
		return nil, liveToolError("storage", "script_preauth", "cannot revoke rule")
	}
	h.recordScriptControl(identity.account, identity.actor, "script_preauth_revoked", out.ID)
	biz.NotifyApproval("script_preauth_revoked", identity.account, "script_preauth "+out.ID+" revoked by "+identity.actor,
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
