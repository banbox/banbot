package live

import (
	"context"
	"strings"
	"time"

	"github.com/banbox/banbot/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// Script pre-authorization, dashboard and Agent surface. Creating a rule and approving a proposal or a
// script change need an admin who re-enters the password; revoking and rejecting only lower privileges.
// The Agent can propose, list and revoke (propose_script_preauth, list_script_preauth, revoke_script_preauth
// in mcp_script_preauth.go); there is deliberately no tool that creates a rule or approves a proposal.

func forbiddenErr() *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "forbidden"}
}

func notFoundErr(reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Reason: reason}
}

func conflictErr(reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: mcp.CodeConflict, Stage: "state", Reason: reason}
}

// scriptPreAuthStatus is the pause state of script trading.
type scriptPreAuthStatus struct {
	KillSwitch core.KillSwitchState `json:"kill_switch"`
	Latched    bool                 `json:"latched"`
	Paused     string               `json:"paused"`
}

func readScriptPreAuthStatus(g *control.ScriptPreAuthGuard) scriptPreAuthStatus {
	return scriptPreAuthStatus{KillSwitch: core.KillSwitch(), Latched: g.Latched(), Paused: g.Paused()}
}

type scriptPreAuthListIn struct {
	Script          string `json:"script,omitempty" query:"script"`
	IncludeInactive bool   `json:"include_inactive,omitempty" query:"include_inactive"`
}

type scriptPreAuthList struct {
	Enabled       bool                    `json:"enabled"`
	RealAccount   bool                    `json:"real_account"`
	CanCreate     bool                    `json:"can_create"`
	Items         []control.ScriptPreAuth `json:"items"`
	KillSwitch    core.KillSwitchState    `json:"kill_switch"`
	Latched       bool                    `json:"latched"`
	Paused        string                  `json:"paused"`
	MaxValidHours int                     `json:"max_valid_hours"`
}

type scriptPreAuthCreateIn struct {
	Script           string   `json:"script"`
	Hash             string   `json:"hash"`
	Carrier          string   `json:"carrier"`
	Symbols          []string `json:"symbols"`
	MaxCost          float64  `json:"max_cost"`
	DailyMaxNotional float64  `json:"daily_max_notional"`
	DailyMaxCount    int      `json:"daily_max_count"`
	ReduceOnly       bool     `json:"reduce_only"`
	ValidFromMS      int64    `json:"valid_from_ms"`
	ValidUntilMS     int64    `json:"valid_until_ms"`
	ValidHours       float64  `json:"valid_hours"`
	Password         string   `json:"password" validate:"required,max=1024"`
}

type scriptRuleIDIn struct {
	ID string `json:"id" validate:"required"`
}

type passwordIn struct {
	Password string `json:"password" validate:"required,max=1024"`
}

type scriptApprovalsIn struct{ op.PageIn }

type scriptApprovalList struct {
	Items        []scriptPending `json:"items"`
	NextCursor   string          `json:"next_cursor,omitempty"`
	PendingCount int             `json:"pending_count"`
	CanApprove   bool            `json:"can_approve"`
	TTLSeconds   int             `json:"ttl_seconds"`
}

func (o scriptApprovalList) Next() string { return o.NextCursor }

type scriptDecideIn struct {
	ID       string `json:"id" validate:"required"`
	Password string `json:"password,omitempty" validate:"max=1024"`
}

// scriptPreAuthOps are the dashboard routes of script pre-authorization.
func (h *apiHandlers) scriptPreAuthOps() []op.Op {
	return []op.Op{
		op.Operation[*apiHandlers, scriptPreAuthListIn, scriptPreAuthList]{
			Meta: op.Meta{Name: "list_script_preauth_rules", Summary: "List script pre-authorization rules of the selected account", Path: "/script_preauth",
				Level: op.Read, Idempotent: true, NoStore: true},
			Handle: func(ctx context.Context, h *apiHandlers, in scriptPreAuthListIn) (scriptPreAuthList, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return scriptPreAuthList{}, err
				}
				g := control.ScriptPreAuthOf(h.deps.Trading)
				if g == nil {
					return scriptPreAuthList{Items: []control.ScriptPreAuth{}, RealAccount: !h.approvalDryRun()}, nil
				}
				rules, lerr := g.List(p.Account, strings.TrimSpace(in.Script), in.IncludeInactive)
				if lerr != nil {
					return scriptPreAuthList{}, &mcp.ToolError{Code: mcp.CodeInternal, Stage: "storage", Reason: "cannot read rules"}
				}
				if rules == nil {
					rules = []control.ScriptPreAuth{}
				}
				st := readScriptPreAuthStatus(g)
				return scriptPreAuthList{Enabled: true, RealAccount: !h.approvalDryRun(), CanCreate: admin && !h.approvalDryRun(), Items: rules,
					KillSwitch: st.KillSwitch, Latched: st.Latched, Paused: st.Paused, MaxValidHours: scriptMaxProposeHour}, nil
			},
		}.Bind(h),
		op.Operation[*apiHandlers, scriptPreAuthCreateIn, control.ScriptPreAuth]{
			Meta: op.Meta{Name: "create_script_preauth", Summary: "Create a script pre-authorization rule (administrator, password required)",
				Method: "POST", Path: "/script_preauth", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *apiHandlers, req scriptPreAuthCreateIn) (control.ScriptPreAuth, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return control.ScriptPreAuth{}, err
				}
				if !admin {
					return control.ScriptPreAuth{}, forbiddenErr()
				}
				g := control.ScriptPreAuthOf(h.deps.Trading)
				if g == nil {
					return control.ScriptPreAuth{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "availability", Reason: "script pre-authorization is not available on this node"}
				}
				if h.approvalDryRun() {
					return control.ScriptPreAuth{}, conflictErr("paper/dry_run accounts need no pre-authorization")
				}
				if err := h.checkPassword(p.TokenExpiry, p.User, req.Password); err != nil {
					return control.ScriptPreAuth{}, err
				}
				if !h.scriptHashKnown(ctx, req.Script, strings.TrimSpace(req.Hash)) {
					return control.ScriptPreAuth{}, op.Invalid("hash", "no stored version of the script has this program hash")
				}
				now := time.Now().UnixMilli()
				rule := control.ScriptPreAuth{
					Script: req.Script, Hash: req.Hash, Account: p.Account, Carrier: req.Carrier, Symbols: req.Symbols,
					MaxCost: req.MaxCost, DailyMaxNotional: req.DailyMaxNotional, DailyMaxCount: req.DailyMaxCount,
					ReduceOnly: req.ReduceOnly, ValidFromMS: req.ValidFromMS, ValidUntilMS: req.ValidUntilMS,
				}
				if rule.ValidFromMS <= 0 {
					rule.ValidFromMS = now
				}
				if rule.ValidUntilMS == 0 && req.ValidHours > 0 {
					rule.ValidUntilMS = rule.ValidFromMS + int64(req.ValidHours*float64(time.Hour/time.Millisecond))
				}
				created, cerr := g.Create(rule, p.User)
				if cerr != nil {
					return control.ScriptPreAuth{}, op.Invalid("rule", cerr.Error())
				}
				h.afterRuleCreated(p.Account, p.User, created)
				return created, nil
			},
		}.Bind(h),
		op.Operation[*apiHandlers, scriptRuleIDIn, control.ScriptPreAuth]{
			Meta: op.Meta{Name: "revoke_preauth_rule", Summary: "Revoke a script pre-authorization rule (write role)",
				Method: "POST", Path: "/script_preauth/revoke", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *apiHandlers, in scriptRuleIDIn) (control.ScriptPreAuth, error) {
				p, _, err := approvalCaller(ctx)
				if err != nil {
					return control.ScriptPreAuth{}, err
				}
				if !writeRole(p.Roles[p.Account]) {
					return control.ScriptPreAuth{}, forbiddenErr()
				}
				g := control.ScriptPreAuthOf(h.deps.Trading)
				if g == nil {
					return control.ScriptPreAuth{}, notFoundErr("script pre-authorization is not available")
				}
				rule, gerr := g.Get(in.ID)
				if gerr != nil || rule.Account != p.Account {
					return control.ScriptPreAuth{}, notFoundErr("unknown rule")
				}
				out, rerr := g.Revoke(rule.ID, p.User)
				if rerr != nil {
					return control.ScriptPreAuth{}, &mcp.ToolError{Code: mcp.CodeInternal, Stage: "storage", Reason: "cannot revoke rule"}
				}
				h.recordScriptControl(p.Account, p.User, "script_preauth_revoked", out.ID)
				control.NotifyApproval(h.deps.Notifications, "script_preauth_revoked", p.Account, "script_preauth "+out.ID+" revoked by "+p.User, map[string]any{"script": out.Script})
				return out, nil
			},
		}.Bind(h),
		op.Operation[*apiHandlers, passwordIn, scriptPreAuthStatus]{
			Meta: op.Meta{Name: "resume_script_trading", Summary: "Re-enable script trading after a kill switch trip was reset (administrator, password required)",
				Method: "POST", Path: "/script_preauth/resume", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *apiHandlers, in passwordIn) (scriptPreAuthStatus, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return scriptPreAuthStatus{}, err
				}
				if !admin {
					return scriptPreAuthStatus{}, forbiddenErr()
				}
				g := control.ScriptPreAuthOf(h.deps.Trading)
				if g == nil {
					return scriptPreAuthStatus{}, notFoundErr("script pre-authorization is not available")
				}
				if err := h.checkPassword(p.TokenExpiry, p.User, in.Password); err != nil {
					return scriptPreAuthStatus{}, err
				}
				if rerr := g.Resume(p.User); rerr != nil {
					return scriptPreAuthStatus{}, conflictErr(rerr.Error())
				}
				h.recordScriptControl(p.Account, p.User, "script_trading", "resumed")
				return readScriptPreAuthStatus(g), nil
			},
		}.Bind(h),
		op.Operation[*apiHandlers, scriptApprovalsIn, scriptApprovalList]{
			Meta: op.Meta{Name: "list_script_approvals", Summary: "List script proposals and confirmation-required script changes, newest first",
				Path: "/script_approvals", Level: op.Read, Idempotent: true, NoStore: true,
				Paging: &op.Paging{Max: 100, Default: 50}},
			Handle: func(ctx context.Context, h *apiHandlers, in scriptApprovalsIn) (scriptApprovalList, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return scriptApprovalList{}, err
				}
				items := h.scriptProposals().list(p.Account)
				if !admin {
					own := items[:0]
					for _, it := range items {
						if it.Applicant == p.User {
							own = append(own, it)
						}
					}
					items = own
				}
				pending := 0
				for _, it := range items {
					if it.Status == "pending" {
						pending++
					}
				}
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return scriptApprovalList{}, err
				}
				out := scriptApprovalList{Items: []scriptPending{}, PendingCount: pending, CanApprove: admin, TTLSeconds: int(scriptProposalTTL.Seconds())}
				if int(offset) < len(items) {
					end := min(int(offset)+in.Limit, len(items))
					out.Items = items[offset:end]
					if end < len(items) {
						out.NextCursor = op.IntCursor(int64(end))
					}
				}
				return out, nil
			},
		}.Bind(h),
		h.decideScriptOp("approve_script_approval", "Approve a pending script proposal or change (administrator, password required)", "/script_approvals/approve", true),
		h.decideScriptOp("reject_script_approval", "Reject a pending script proposal or change (administrator)", "/script_approvals/reject", false),
	}
}

func (h *apiHandlers) decideScriptOp(name, summary, path string, approve bool) op.Op {
	return op.Operation[*apiHandlers, scriptDecideIn, scriptPending]{
		Meta: op.Meta{Name: name, Summary: summary, Method: "POST", Path: path, Level: op.Read, NoStore: true},
		Handle: func(ctx context.Context, h *apiHandlers, in scriptDecideIn) (scriptPending, error) {
			p, admin, err := approvalCaller(ctx)
			if err != nil {
				return scriptPending{}, err
			}
			if !admin {
				return scriptPending{}, forbiddenErr()
			}
			store := h.scriptProposals()
			cur, ok := store.get(in.ID)
			if !ok || cur.Account != p.Account {
				return scriptPending{}, notFoundErr("script approval not found")
			}
			if p.User == cur.Applicant {
				return scriptPending{}, forbiddenErr()
			}
			if approve {
				if in.Password == "" {
					return scriptPending{}, op.Invalid("password", "password is required")
				}
				if err := h.checkPassword(p.TokenExpiry, p.User, in.Password); err != nil {
					return scriptPending{}, err
				}
			}
			it, cerr := store.claim(in.ID, p.Account, p.User)
			if cerr != nil {
				if cerr == errScriptPendingNotFound {
					return scriptPending{}, notFoundErr("script approval not found")
				}
				return scriptPending{}, conflictErr(cerr.Error())
			}
			if !approve {
				out := store.finish(in.ID, "rejected", "rejected by "+p.User, nil)
				control.NotifyApproval(h.deps.Notifications, "script_approval_rejected", p.Account, "script approval "+in.ID+" rejected by "+p.User, map[string]any{"approval_id": in.ID})
				return out, nil
			}
			return h.executeScriptApproval(ctx, store, it, p.Account, p.User)
		},
	}.Bind(h)
}

func (h *apiHandlers) executeScriptApproval(ctx context.Context, store *scriptProposals, it *scriptPending, account, user string) (scriptPending, error) {
	fail := func(status, reason string, code string) (scriptPending, error) {
		store.finish(it.ID, status, reason, nil)
		control.NotifyApproval(h.deps.Notifications, "script_approval_"+status, account, "script approval "+it.ID+" "+status+": "+reason, map[string]any{"approval_id": it.ID})
		return scriptPending{}, &mcp.ToolError{Code: code, Stage: "state", Reason: reason}
	}
	if core.KillSwitchTripped() {
		return fail("stale", "the kill switch is tripped", mcp.CodeConflict)
	}
	if it.Kind == "preauth" {
		g := control.ScriptPreAuthOf(h.deps.Trading)
		if g == nil || it.Rule == nil {
			return fail("failed", "script pre-authorization is not available", mcp.CodeUnavailable)
		}
		if !h.scriptHashKnown(ctx, it.Rule.Script, it.Rule.Hash) {
			return fail("stale", "the script version no longer exists", mcp.CodeConflict)
		}
		rule := *it.Rule
		rule.ValidFromMS = time.Now().UnixMilli()
		rule.ValidUntilMS = rule.ValidFromMS + int64(it.ValidHours*float64(time.Hour/time.Millisecond))
		created, err := g.Create(rule, user)
		if err != nil {
			return fail("failed", err.Error(), mcp.CodeInvalidArgument)
		}
		h.afterRuleCreated(account, user, created)
		return store.finish(it.ID, "approved", "", &created), nil
	}
	fp, err := it.recheck(ctx)
	if err != nil || fp != it.Fingerprint {
		return fail("stale", "the script, activation or pre-authorization changed since the request; ask the agent to request again", mcp.CodeConflict)
	}
	if err := it.apply(ctx); err != nil {
		return fail("failed", "apply failed: "+err.Error(), mcp.CodeConflict)
	}
	h.recordScriptControl(account, user, "script_"+it.Kind, it.Script)
	control.NotifyApproval(h.deps.Notifications, "script_"+it.Kind+"_approved", account, it.Kind+" of script "+it.Script+" approved by "+user, map[string]any{"approval_id": it.ID})
	return store.finish(it.ID, "approved", "", nil), nil
}

// scriptHashKnown reports whether a stored version of name has this program hash.
func (h *apiHandlers) scriptHashKnown(ctx context.Context, name, hash string) bool {
	env := h.scriptEnv()
	if env == nil || env.Store == nil {
		return false
	}
	hist, err := env.Store.History(ctx, name)
	if err != nil {
		return false
	}
	for _, v := range hist {
		if v.Hash == hash {
			return true
		}
	}
	return false
}

func (h *apiHandlers) afterRuleCreated(account, user string, r control.ScriptPreAuth) {
	h.recordScriptControl(account, user, "script_preauth_created", r.ID)
	control.NotifyApproval(h.deps.Notifications, "script_preauth_created", account, "script_preauth created: "+r.Summary()+" by "+user,
		map[string]any{"script": r.Script, "approval_id": r.ID})
}
