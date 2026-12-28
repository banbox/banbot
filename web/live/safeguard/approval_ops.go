package safeguard

import (
	"context"
	"strings"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// approvalPageMax bounds one page of approvals and operations.
const approvalPageMax = approval.MaxListLimit

// checkPassword re-verifies the logged-in user's password against a still-valid token. Failures are
// counted per user and client IP with the login_guard lockout rules; a source that logged in or passed a
// re-check recently is locked only by its own failures (access.AllowRecheck).
func (h *Safeguard) checkPassword(p op.Principal, password string) error {
	if !time.Now().Before(p.TokenExpiry) {
		return &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authentication", Field: "password", Reason: "login expired"}
	}
	// The limiter keeps its keys, so they must not share the request buffer.
	ip, user := strings.Clone(p.IP), strings.Clone(p.User)
	guard, guardCfg := h.RecheckLimiter()
	if wait := guard.AllowRecheck(guardCfg, ip, user); wait > 0 {
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Field: "password", Reason: "too many password attempts",
			Retryable: true, RetryAfterMS: int64(wait) * 1000}
	}
	slots := killPasswordSlots
	if a := h.Approvals; a != nil {
		slots = a.PasswordSlots
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	default:
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "authentication", Field: "password", Reason: "too many password checks in flight"}
	}
	for _, candidate := range h.ApiUsers() {
		if candidate != nil && candidate.Username == user {
			if access.VerifyAPIPassword(candidate, password) {
				guard.Success(ip, user)
				guard.Trust(ip, user)
				return nil
			}
			break
		}
	}
	guard.FailRecheck(guardCfg, ip, user)
	return &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authentication", Field: "password", Reason: "password is not correct"}
}

// approvalCaller is the dashboard login behind an approval operation and whether it administers the account.
// Strings are copied: request buffers are reused, while user and account outlive the request in stored rules,
// audit events and notifications.
func approvalCaller(ctx context.Context) (p op.Principal, admin bool, err error) {
	p, err = op.RequireAccount(ctx)
	if err != nil {
		return p, false, err
	}
	if p.User == "" || p.Roles == nil {
		return p, false, &mcp.ToolError{Code: mcp.CodeUnauthorized, Stage: "authentication", Reason: "login required"}
	}
	p.User, p.Account = strings.Clone(p.User), strings.Clone(p.Account)
	return p, strings.EqualFold(p.Roles[p.Account], "admin"), nil
}

type approvalListIn struct{ op.PageIn }

type approvalListOut struct {
	Enabled      bool                 `json:"enabled"`
	CanApprove   bool                 `json:"can_approve"`
	CanVerify    bool                 `json:"can_verify"`
	PendingCount int                  `json:"pending_count"`
	RealAccount  bool                 `json:"real_account"`
	KillSwitch   core.KillSwitchState `json:"kill_switch"`
	Items        []approval.View      `json:"items"`
	NextCursor   string               `json:"next_cursor,omitempty"`
}

func (o approvalListOut) Next() string { return o.NextCursor }

type approvalIDIn struct {
	ID string `json:"id" query:"id" validate:"required"`
}

type approvalDecideIn struct {
	ID       string `json:"id" validate:"required"`
	Password string `json:"password" validate:"required,max=1024"`
}

type approvalRulesIn struct{}

// approvalOps are the dashboard approval routes and the read-only rule view the Agent can restate.
func (h *Safeguard) ApprovalOps() []op.Op {
	decide := func(name, summary, path string, approve bool) op.Op {
		return op.Operation[*Safeguard, approvalDecideIn, approval.View]{
			Meta: op.Meta{Name: name, Summary: summary, Method: "POST", Path: path, Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, in approvalDecideIn) (approval.View, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return approval.View{}, err
				}
				a := h.Approvals
				record, err := a.Decide(p.Account, p.User, in.ID, admin, approve, func() error {
					return h.checkPassword(p, in.Password)
				})
				if err != nil {
					return approval.View{}, err
				}
				return a.View(record), nil
			},
		}.Bind(h)
	}
	return []op.Op{
		op.Operation[*Safeguard, approvalListIn, approvalListOut]{
			Meta: op.Meta{Name: "list_approvals", Summary: "List approval requests of the selected account, newest first", Path: "/approvals",
				Level: op.Read, Idempotent: true, NoStore: true, Paging: &op.Paging{Max: approvalPageMax, Default: approvalPageMax}},
			Handle: func(ctx context.Context, h *Safeguard, in approvalListIn) (approvalListOut, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return approvalListOut{}, err
				}
				a := h.Approvals
				out := approvalListOut{Items: []approval.View{}, KillSwitch: h.Deps.Kill.State(), RealAccount: a != nil && a.Real}
				if a != nil {
					before, err := op.ParseIntCursor(in.Cursor)
					if err != nil {
						return out, err
					}
					applicant := p.User
					if admin {
						applicant = ""
					}
					records, pending, next, err := a.Store.List(a.Policy.Node, p.Account, applicant, time.Now().UnixMilli(), before, in.Limit)
					if err != nil {
						return out, approval.ToolError(err)
					}
					out.PendingCount = pending
					for _, record := range records {
						out.Items = append(out.Items, a.View(record))
					}
					if next > 0 {
						out.NextCursor = op.IntCursor(next)
					}
				}
				out.Enabled = h.ApprovalEnvOK() && !a.Blocked()
				out.CanApprove = admin && out.Enabled
				out.CanVerify = admin && a != nil
				return out, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, approvalIDIn, approval.View]{
			Meta: op.Meta{Name: "get_approval", Summary: "Read one approval request; non-administrators see their own", Path: "/approval",
				Level: op.Read, Idempotent: true, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, in approvalIDIn) (approval.View, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return approval.View{}, err
				}
				record, err := h.Approvals.Lookup(p.Account, p.User, admin, in.ID)
				if err != nil {
					return approval.View{}, err
				}
				return h.Approvals.Detail(record), nil
			},
		}.Bind(h),
		decide("approve_approval", "Approve a pending approval request and dispatch it (administrator, password required)", "/approval/approve", true),
		decide("reject_approval", "Reject a pending approval request (administrator, password required)", "/approval/reject", false),
		op.Operation[*Safeguard, approvalDecideIn, approval.View]{
			Meta: op.Meta{Name: "verify_approval", Summary: "Confirm the outcome of an unresolved approval (administrator, password required)",
				Method: "POST", Path: "/approval/verify", Level: op.Read, NoStore: true},
			Handle: func(ctx context.Context, h *Safeguard, in approvalDecideIn) (approval.View, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return approval.View{}, err
				}
				a := h.Approvals
				record, err := a.Verify(p.Account, p.User, in.ID, admin, func() error {
					return h.checkPassword(p, in.Password)
				})
				if err != nil {
					return approval.View{}, err
				}
				return a.Detail(record), nil
			},
		}.Bind(h),
		h.ApprovalRulesOp(),
	}
}

// approvalRulesOp is the read-only view of the approval limits, for the dashboard and the Agent.
func (h *Safeguard) ApprovalRulesOp() op.Op {
	return op.Operation[*Safeguard, approvalRulesIn, approval.RulesView]{
		Meta: op.Meta{Name: "list_approval_rules", Summary: "List the approval rules (limits, validity window, reduce-only, daily and window usage) that apply to the selected account",
			Path: "/approval_rules", Level: op.Read, Idempotent: true, NoStore: true},
		Handle: func(ctx context.Context, h *Safeguard, _ approvalRulesIn) (approval.RulesView, error) {
			p, err := op.RequireAccount(ctx)
			if err != nil {
				return approval.RulesView{}, err
			}
			a := h.Approvals
			return a.Rules(p.Account, a != nil && h.ApprovalEnvOK() && !a.Blocked()), nil
		},
	}.Bind(h)
}

// operationStatus is the short status of one of the caller's own approval operations.
type operationStatus struct {
	ID          string `json:"id"`
	Action      string `json:"action"`
	Status      string `json:"status"`
	CreatedAtMS int64  `json:"created_at_ms"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
}

type operationsIn struct{ op.PageIn }

// writeExposure is what the filed-for-approval writes carry: the gateway may forward them as requests.
const writeExposure = op.ExposeLocal | op.ExposeRemote | op.ExposeGatewayWrite

// operationReadOps are the Agent's reads of its own approval operations; the gateway allows them with any write grant.
func (h *Safeguard) operationReadOps() []op.Op {
	return []op.Op{
		op.Operation[*Safeguard, approvalIDIn, approval.View]{
			Meta: op.Meta{Name: "get_operation", Summary: "Read your own approval operation by ID from an approval request or list_operations",
				Level: op.Read, Idempotent: true, Exposure: writeExposure},
			Handle: func(ctx context.Context, h *Safeguard, in approvalIDIn) (approval.View, error) {
				id, err := access.McpIdentity(ctx)
				if err != nil {
					return approval.View{}, err
				}
				a := h.Approvals
				notFound := &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "not_found", Field: "id", Reason: "operation not found"}
				if a == nil || !approval.ValidID(in.ID) {
					return approval.View{}, notFound
				}
				record, err := a.Store.Get(a.Policy.Node, id.Account, in.ID)
				if err != nil && approval.ToolError(err).Code == mcp.CodeNotFound || err == nil && record.Applicant != id.User {
					return approval.View{}, notFound
				}
				if err != nil {
					return approval.View{}, common.LiveToolError("execution", "id", "approval journal unavailable")
				}
				return a.Detail(record), nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, operationsIn, op.Page[operationStatus]]{
			Meta: op.Meta{Name: "list_operations", Summary: "List your recent approval operations for the selected account, newest first. Use get_operation for details by ID.",
				Level: op.Read, Idempotent: true, Exposure: writeExposure, Paging: &op.Paging{Max: approvalPageMax, Default: approvalPageMax}},
			Handle: func(ctx context.Context, h *Safeguard, in operationsIn) (op.Page[operationStatus], error) {
				id, err := access.McpIdentity(ctx)
				if err != nil {
					return op.Page[operationStatus]{}, err
				}
				if id.User == "" {
					return op.Page[operationStatus]{}, common.LiveToolError("authorization", "user", "an authenticated user is required")
				}
				out := op.Page[operationStatus]{Items: []operationStatus{}}
				a := h.Approvals
				if a == nil {
					return out, nil
				}
				before, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return out, err
				}
				records, _, next, err := a.Store.List(a.Policy.Node, id.Account, id.User, time.Now().UnixMilli(), before, in.Limit)
				if err != nil {
					return out, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "approval journal unavailable"}
				}
				for _, record := range records {
					status, _ := a.OperationStatus(record)
					out.Items = append(out.Items, operationStatus{ID: record.ID, Action: record.Action, Status: status,
						CreatedAtMS: record.CreatedAtMS, ExpiresAtMS: record.ExpiresAtMS})
				}
				if next > 0 {
					out.NextCursor = op.IntCursor(next)
				}
				return out, nil
			},
		}.Bind(h),
	}
}

// approvalRequest is the reply of a write tool: the approval request an administrator must decide.
type approvalRequest struct {
	Account              string           `json:"account"`
	Node                 string           `json:"node"`
	Action               string           `json:"action"`
	ConfirmationRequired bool             `json:"confirmation_required"`
	ApprovalID           string           `json:"approval_id"`
	ApprovalURL          string           `json:"approval_url"`
	ApprovalURLNote      string           `json:"approval_url_note,omitempty"`
	ExpiresAtMS          int64            `json:"expires_at_ms"`
	Preview              approval.Preview `json:"preview"`
	Status               string           `json:"status"`
}

type confirmationIn struct {
	IdempotencyKey string `json:"idempotency_key" validate:"required" jsonschema:"Stable key for requesting this approval. Reuse only for the same action and parameters."`
	Confirm        bool   `json:"confirm,omitempty" jsonschema:"Deprecated. True is always rejected. Approve through the dashboard."`
}

type switchIn struct {
	confirmationIn
	Enabled      bool `json:"enabled"`
	DisableHours int  `json:"disable_hours,omitempty"`
}

func (in *switchIn) Validate() error {
	if in.Enabled && in.DisableHours != 0 || !in.Enabled && (in.DisableHours < 1 || in.DisableHours > 168) {
		return op.Invalid("disable_hours", "resume entry or pause it for 1 to 168 hours")
	}
	return nil
}

type closeOrderIn struct {
	confirmationIn
	OrderID int64 `json:"order_id" validate:"gt=0"`
}

type forceEntryIn struct {
	confirmationIn
	control.RemoteJobID
	Side     string  `json:"side" validate:"oneof=long short"`
	Cost     float64 `json:"cost" validate:"gt=0"`
	Limit    float64 `json:"limit,omitempty" validate:"gte=0"`
	StopLoss float64 `json:"stop_loss,omitempty" validate:"gte=0"`
}

type jobParamsIn struct {
	confirmationIn
	control.RemoteJobID
	Params map[string]*float64 `json:"params" validate:"required,min=1"`
}

type jobEnabledIn struct {
	confirmationIn
	control.RemoteJobID
	Enabled bool `json:"enabled"`
}

// writeOps are the Agent's write tools: each files an approval request, nothing executes before an
// administrator approves it in the dashboard. The gateway may forward them (ExposeGatewayWrite).
func (h *Safeguard) WriteOps() []op.Op {
	meta := func(name, summary string, level op.Level) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: level, Exposure: writeExposure}
	}
	return slicesConcat(h.operationReadOps(), []op.Op{
		op.Operation[*Safeguard, switchIn, approvalRequest]{
			Meta: meta("set_trading_switch", "Resume new entries or pause them for 1 to 168 hours", op.Operate),
			Handle: func(ctx context.Context, h *Safeguard, in switchIn) (approvalRequest, error) {
				return h.fileApproval(ctx, in.confirmationIn, control.RemoteCommand{
					Action: control.RemoteActionSetEntryPause, Enable: in.Enabled, DisableHours: in.DisableHours})
			},
		}.Bind(h),
		op.Operation[*Safeguard, closeOrderIn, approvalRequest]{
			Meta: meta("close_order", "Close a single bot order by ID", op.Operate),
			Handle: func(ctx context.Context, h *Safeguard, in closeOrderIn) (approvalRequest, error) {
				return h.fileApproval(ctx, in.confirmationIn, control.RemoteCommand{Action: control.RemoteActionCloseOrder, OrderID: in.OrderID})
			},
		}.Bind(h),
		op.Operation[*Safeguard, confirmationIn, approvalRequest]{
			Meta: meta("close_all_orders", "Close all active bot orders for the selected account", op.Trade),
			Handle: func(ctx context.Context, h *Safeguard, in confirmationIn) (approvalRequest, error) {
				return h.fileApproval(ctx, in, control.RemoteCommand{Action: control.RemoteActionCloseOrder, All: true})
			},
		}.Bind(h),
		op.Operation[*Safeguard, forceEntryIn, approvalRequest]{
			Meta: meta("force_enter", "Submit a manual entry through an active strategy task", op.Trade),
			Handle: func(ctx context.Context, h *Safeguard, in forceEntryIn) (approvalRequest, error) {
				return h.fileApproval(ctx, in.confirmationIn, control.RemoteCommand{
					Action: control.RemoteActionForceEnter, Job: in.RemoteJobID,
					Entry: control.RemoteEntry{Side: in.Side, Cost: in.Cost, Limit: in.Limit, StopLoss: in.StopLoss}})
			},
		}.Bind(h),
		op.Operation[*Safeguard, jobParamsIn, approvalRequest]{
			Meta: meta("set_job_params", "Set declared numeric parameters on one active strategy task", op.Trade),
			Handle: func(ctx context.Context, h *Safeguard, in jobParamsIn) (approvalRequest, error) {
				params := make(map[string]float64, len(in.Params))
				for name, value := range in.Params {
					if value == nil {
						return approvalRequest{}, op.Invalid("params", "strategy parameter values must be numeric")
					}
					params[name] = *value
				}
				return h.fileApproval(ctx, in.confirmationIn, control.RemoteCommand{
					Action: control.RemoteActionSetJobParams, Job: in.RemoteJobID, Params: params})
			},
		}.Bind(h),
		op.Operation[*Safeguard, jobEnabledIn, approvalRequest]{
			Meta: meta("set_job_enabled", "Pause or resume new entries for a strategy task", op.Trade),
			Handle: func(ctx context.Context, h *Safeguard, in jobEnabledIn) (approvalRequest, error) {
				return h.fileApproval(ctx, in.confirmationIn, control.RemoteCommand{
					Action: control.RemoteActionSetJobEnabled, Job: in.RemoteJobID, Enable: in.Enabled})
			},
		}.Bind(h),
	})
}

// fileApproval files cmd as an approval request for the caller of an MCP write tool.
func (h *Safeguard) fileApproval(ctx context.Context, in confirmationIn, cmd control.RemoteCommand) (approvalRequest, error) {
	id, err := access.McpIdentity(ctx)
	if err != nil {
		return approvalRequest{}, err
	}
	if in.Confirm {
		return approvalRequest{}, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm", Reason: "approve through the dashboard"}
	}
	a := h.Approvals
	if a == nil {
		if h.Deps.Kill.Tripped() {
			return approvalRequest{}, common.LiveToolError("authorization", "kill_switch", "kill switch tripped: agent writes are stopped until an admin resets it")
		}
		reason := "approvals are disabled for this account"
		if h.ApprovalsOff != "" {
			reason += ": " + h.ApprovalsOff
		}
		return approvalRequest{}, common.LiveToolError("authorization", "action", reason)
	}
	record, err := a.Request(approval.Identity{User: id.User, Actor: id.Actor, Account: id.Account, KeyID: id.KeyID}, in.IdempotencyKey, cmd)
	if err != nil {
		return approvalRequest{}, err
	}
	status, _ := a.OperationStatus(record)
	link, note := h.dashboardLink(ctx, approval.ApprovalPath(record.ID))
	return approvalRequest{Account: record.Account, Node: record.Node, Action: record.Action, ConfirmationRequired: true,
		ApprovalID: record.ID, ApprovalURL: link, ApprovalURLNote: note, ExpiresAtMS: record.ExpiresAtMS,
		Preview: record.Preview, Status: status}, nil
}

func slicesConcat(a, b []op.Op) []op.Op { return append(append([]op.Op(nil), a...), b...) }
