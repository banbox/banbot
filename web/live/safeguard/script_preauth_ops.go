package safeguard

import (
	"context"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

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

func (h *Safeguard) readScriptPreAuthStatus(g *control.ScriptPreAuthGuard) scriptPreAuthStatus {
	return scriptPreAuthStatus{KillSwitch: h.Deps.Kill.State(), Latched: g.Latched(), Paused: g.Paused()}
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
	Items        []ScriptPending `json:"items"`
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
func (h *Safeguard) ScriptPreAuthOps() []op.Op {
	return []op.Op{
		op.Operation[*Safeguard, scriptPreAuthListIn, scriptPreAuthList]{
			Meta: op.Meta{Name: "list_script_preauth_rules", Summary: "List script pre-authorization rules of the selected account", Path: "/script_preauth",
				Level: op.Read, Idempotent: true, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, in scriptPreAuthListIn) (scriptPreAuthList, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return scriptPreAuthList{}, err
				}
				g := control.ScriptPreAuthOf(h.Deps.Trading)
				if g == nil {
					return scriptPreAuthList{Items: []control.ScriptPreAuth{}, RealAccount: !h.ApprovalDryRun()}, nil
				}
				rules, lerr := g.List(p.Account, strings.TrimSpace(in.Script), in.IncludeInactive)
				if lerr != nil {
					return scriptPreAuthList{}, &mcp.ToolError{Code: mcp.CodeInternal, Stage: "storage", Reason: "cannot read rules"}
				}
				if rules == nil {
					rules = []control.ScriptPreAuth{}
				}
				st := h.readScriptPreAuthStatus(g)
				return scriptPreAuthList{Enabled: true, RealAccount: !h.ApprovalDryRun(), CanCreate: admin && !h.ApprovalDryRun(), Items: rules,
					KillSwitch: st.KillSwitch, Latched: st.Latched, Paused: st.Paused, MaxValidHours: scriptMaxProposeHour}, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, scriptPreAuthCreateIn, control.ScriptPreAuth]{
			Meta: op.Meta{Name: "create_script_preauth", Summary: "Create a script pre-authorization rule (administrator, password required)",
				Method: "POST", Path: "/script_preauth", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, req scriptPreAuthCreateIn) (control.ScriptPreAuth, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return control.ScriptPreAuth{}, err
				}
				if !admin {
					return control.ScriptPreAuth{}, forbiddenErr()
				}
				g := control.ScriptPreAuthOf(h.Deps.Trading)
				if g == nil {
					return control.ScriptPreAuth{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "availability", Reason: "script pre-authorization is not available on this node"}
				}
				if h.ApprovalDryRun() {
					return control.ScriptPreAuth{}, conflictErr("paper/dry_run accounts need no pre-authorization")
				}
				if err := h.checkPassword(p, req.Password); err != nil {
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
				h.afterRuleCreated(p.Account, p.User, "", created)
				return created, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, scriptRuleIDIn, control.ScriptPreAuth]{
			Meta: op.Meta{Name: "revoke_preauth_rule", Summary: "Revoke a script pre-authorization rule (write role)",
				Method: "POST", Path: "/script_preauth/revoke", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, in scriptRuleIDIn) (control.ScriptPreAuth, error) {
				p, _, err := approvalCaller(ctx)
				if err != nil {
					return control.ScriptPreAuth{}, err
				}
				if !writeRole(p.Roles[p.Account]) {
					return control.ScriptPreAuth{}, forbiddenErr()
				}
				g := control.ScriptPreAuthOf(h.Deps.Trading)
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
				h.recordScriptControl(control.RemoteSourceWeb, p.Account, p.User, "script_preauth_revoked", out.ID)
				control.NotifyApproval(h.Deps.Notifications, "script_preauth_revoked", p.Account, "script_preauth "+out.ID+" revoked by "+p.User, map[string]any{"script": out.Script})
				return out, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, passwordIn, scriptPreAuthStatus]{
			Meta: op.Meta{Name: "resume_script_trading", Summary: "Re-enable script trading after a kill switch trip was reset (administrator, password required)",
				Method: "POST", Path: "/script_preauth/resume", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, in passwordIn) (scriptPreAuthStatus, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return scriptPreAuthStatus{}, err
				}
				if !admin {
					return scriptPreAuthStatus{}, forbiddenErr()
				}
				g := control.ScriptPreAuthOf(h.Deps.Trading)
				if g == nil {
					return scriptPreAuthStatus{}, notFoundErr("script pre-authorization is not available")
				}
				if err := h.checkPassword(p, in.Password); err != nil {
					return scriptPreAuthStatus{}, err
				}
				if rerr := g.Resume(p.User); rerr != nil {
					return scriptPreAuthStatus{}, conflictErr(rerr.Error())
				}
				h.recordScriptControl(control.RemoteSourceWeb, p.Account, p.User, "script_trading", "resumed")
				return h.readScriptPreAuthStatus(g), nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, scriptApprovalsIn, scriptApprovalList]{
			Meta: op.Meta{Name: "list_script_approvals", Summary: "List script proposals and confirmation-required script changes, newest first",
				Path: "/script_approvals", Level: op.Read, Idempotent: true, NoStore: true,
				Paging: &op.Paging{Max: 100, Default: 50}},
			Handle: func(ctx context.Context, h *Safeguard, in scriptApprovalsIn) (scriptApprovalList, error) {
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
				offset, err := op.ParseOffsetCursor(in.Cursor)
				if err != nil {
					return scriptApprovalList{}, err
				}
				out := scriptApprovalList{Items: []ScriptPending{}, PendingCount: pending, CanApprove: admin, TTLSeconds: int(scriptProposalTTL.Seconds())}
				if offset < len(items) {
					end := min(offset+in.Limit, len(items))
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

func (h *Safeguard) decideScriptOp(name, summary, path string, approve bool) op.Op {
	return op.Operation[*Safeguard, scriptDecideIn, ScriptPending]{
		Meta: op.Meta{Name: name, Summary: summary, Method: "POST", Path: path, Level: op.Read, NoStore: true},
		Handle: func(ctx context.Context, h *Safeguard, in scriptDecideIn) (ScriptPending, error) {
			p, admin, err := approvalCaller(ctx)
			if err != nil {
				return ScriptPending{}, err
			}
			if !admin {
				return ScriptPending{}, forbiddenErr()
			}
			store := h.scriptProposals()
			cur, ok := store.get(in.ID)
			if !ok || cur.Account != p.Account {
				return ScriptPending{}, notFoundErr("script approval not found")
			}
			if p.User == cur.Applicant {
				return ScriptPending{}, forbiddenErr()
			}
			if approve {
				if in.Password == "" {
					return ScriptPending{}, op.Invalid("password", "password is required")
				}
				if err := h.checkPassword(p, in.Password); err != nil {
					return ScriptPending{}, err
				}
			}
			it, cerr := store.claim(in.ID, p.Account, p.User)
			if cerr != nil {
				if cerr == errScriptPendingNotFound {
					return ScriptPending{}, notFoundErr("script approval not found")
				}
				return ScriptPending{}, conflictErr(cerr.Error())
			}
			if !approve {
				out := store.finish(in.ID, "rejected", "rejected by "+p.User, nil)
				control.NotifyApproval(h.Deps.Notifications, "script_approval_rejected", p.Account, "script approval "+in.ID+" rejected by "+p.User, map[string]any{"approval_id": in.ID})
				return out, nil
			}
			return h.executeScriptApproval(ctx, store, it, p.Account, p.User)
		},
	}.Bind(h)
}

func (h *Safeguard) executeScriptApproval(ctx context.Context, store *ScriptProposals, it *ScriptPending, account, user string) (ScriptPending, error) {
	fail := func(status, reason string, code string) (ScriptPending, error) {
		store.finish(it.ID, status, reason, nil)
		control.NotifyApproval(h.Deps.Notifications, "script_approval_"+status, account, "script approval "+it.ID+" "+status+": "+reason, map[string]any{"approval_id": it.ID})
		return ScriptPending{}, &mcp.ToolError{Code: code, Stage: "state", Reason: reason}
	}
	if h.Deps.Kill.Tripped() {
		return fail("stale", "the kill switch is tripped", mcp.CodeConflict)
	}
	// The key, its creator's role and level, and the rule are judged again: any of them may have been lowered.
	if it.Key != nil {
		if _, ok := h.pairedKey(it.Key.ID, account); !ok {
			return fail("stale", "the AI client key behind the request was revoked or expired", mcp.CodeConflict)
		}
	}
	limit, why := h.agentScriptRule(it.Applicant, account, it.scriptRequest())
	if why != "" {
		return fail("stale", why, mcp.CodeConflict)
	}
	// an account attached since the request shares the registry too
	if it.Kind != "preauth" && isAgent(it.Applicant) && h.servesSeveralAccounts() {
		return fail("stale", sharedRegistryWhy, mcp.CodeConflict)
	}
	if it.Kind == "preauth" {
		g := control.ScriptPreAuthOf(h.Deps.Trading)
		if g == nil || it.Rule == nil {
			return fail("failed", "script pre-authorization is not available", mcp.CodeUnavailable)
		}
		if !h.scriptHashKnown(ctx, it.Rule.Script, it.Rule.Hash) {
			return fail("stale", "the script version no longer exists", mcp.CodeConflict)
		}
		rule := *it.Rule
		rule.ValidFromMS = time.Now().UnixMilli()
		rule.ValidUntilMS = rule.ValidFromMS + int64(it.ValidHours*float64(time.Hour/time.Millisecond))
		if limit != nil {
			if end := ruleEnd(limit); !end.IsZero() {
				rule.ValidUntilMS = min(rule.ValidUntilMS, end.UnixMilli())
			}
		}
		// judged and stored under one lock, so two approvals cannot both take the last of the budget
		store.mu.Lock()
		if limit != nil {
			why = h.preauthBudget(limit, it.Applicant, account, rule, nil)
		}
		var created control.ScriptPreAuth
		var err error
		if why == "" {
			created, err = g.Create(rule, user)
		}
		store.mu.Unlock()
		if why != "" {
			return fail("stale", why, mcp.CodeConflict)
		}
		if err != nil {
			return fail("failed", err.Error(), mcp.CodeInvalidArgument)
		}
		h.afterRuleCreated(account, user, it.Applicant, created)
		return store.finish(it.ID, "approved", "", &created), nil
	}
	fp, err := it.recheck(ctx)
	if err != nil || fp != it.Fingerprint {
		return fail("stale", "the script, activation or pre-authorization changed since the request; ask the agent to request again", mcp.CodeConflict)
	}
	if err := it.apply(ctx); err != nil {
		return fail("failed", "apply failed: "+err.Error(), mcp.CodeConflict)
	}
	// The applicant of a paired key is agent:<key id>, so the row names the key.
	h.recordScriptControl(control.RemoteSourceWeb, account, user, "script_"+it.Kind, it.Script+" requested_by="+it.Applicant)
	control.NotifyApproval(h.Deps.Notifications, "script_"+it.Kind+"_approved", account, it.Kind+" of script "+it.Script+" approved by "+user, map[string]any{"approval_id": it.ID})
	return store.finish(it.ID, "approved", "", nil), nil
}

// scriptHashKnown reports whether a stored version of name has this program hash.
func (h *Safeguard) scriptHashKnown(ctx context.Context, name, hash string) bool {
	env := h.ScriptEnv()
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

// afterRuleCreated records and announces a new rule; applicant is who proposed it, "" for a rule an
// administrator wrote.
func (h *Safeguard) afterRuleCreated(account, user, applicant string, r control.ScriptPreAuth) {
	target := r.ID
	if applicant != "" {
		target += " requested_by=" + applicant
	}
	h.recordScriptControl(control.RemoteSourceWeb, account, user, "script_preauth_created", target)
	control.NotifyApproval(h.Deps.Notifications, "script_preauth_created", account, "script_preauth created: "+r.Summary()+" by "+user,
		map[string]any{"script": r.Script, "approval_id": r.ID})
}
