package live

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
)

type liveMCPConfirmation struct {
	IdempotencyKey string `json:"idempotency_key" jsonschema:"Stable key for requesting this approval. Reuse only for the same action and parameters."`
	Confirm        bool   `json:"confirm,omitempty" jsonschema:"Deprecated. True is always rejected. Approve through the dashboard."`
}

type liveMCPSwitch struct {
	liveMCPConfirmation
	Enabled      bool `json:"enabled"`
	DisableHours int  `json:"disable_hours,omitempty"`
}

type liveMCPClose struct {
	liveMCPConfirmation
	OrderID int64 `json:"order_id"`
}

type liveMCPEntry struct {
	liveMCPConfirmation
	biz.RemoteJobID
	Side     string  `json:"side"`
	Cost     float64 `json:"cost"`
	Limit    float64 `json:"limit,omitempty"`
	StopLoss float64 `json:"stop_loss,omitempty"`
}

type liveMCPJobParams struct {
	liveMCPConfirmation
	biz.RemoteJobID
	Params map[string]*float64 `json:"params"`
}

type liveMCPJobEnabled struct {
	liveMCPConfirmation
	biz.RemoteJobID
	Enabled bool `json:"enabled"`
}

func (h *apiHandlers) registerMCPWrites(r *mcp.Registry) {
	h.registerKillSwitchTools(r)
	mcp.Register(r, "get_operation", "Read your own approval operation by ID from an approval request or list_operations", mcp.Read,
		func(ctx context.Context, args struct {
			ID string `json:"id"`
		}, _ *mcp.Source) (any, error) {
			identity, err := mcpIdentity(ctx)
			if err != nil {
				return nil, err
			}
			a := h.approvals
			if a == nil || !validApprovalID(args.ID) {
				return nil, liveToolError("not_found", "id", "operation not found")
			}
			record, err := a.store.get(a.policy.Node, identity.account, args.ID)
			if errors.Is(err, errApprovalNotFound) || err == nil && record.Applicant != identity.user {
				return nil, liveToolError("not_found", "id", "operation not found")
			}
			if err != nil {
				return nil, liveToolError("execution", "id", "approval journal unavailable")
			}
			return h.approvalDetail(record), nil
		})
	mcp.Register(r, "set_trading_switch", "Resume new entries or pause them for 1 to 168 hours", mcp.Operate,
		func(ctx context.Context, args liveMCPSwitch, _ *mcp.Source) (any, error) {
			if args.Enabled && args.DisableHours != 0 || !args.Enabled && (args.DisableHours < 1 || args.DisableHours > 168) {
				return nil, liveToolError("validation", "disable_hours", "resume entry or pause it for 1 to 168 hours")
			}
			return h.mcpWrite(ctx, args.liveMCPConfirmation, biz.RemoteCommand{
				Action: biz.RemoteActionSetEntryPause, Enable: args.Enabled, DisableHours: args.DisableHours,
			})
		})
	mcp.Register(r, "close_order", "Close a single bot order by ID", mcp.Operate,
		func(ctx context.Context, args liveMCPClose, _ *mcp.Source) (any, error) {
			if args.OrderID <= 0 {
				return nil, liveToolError("validation", "order_id", "expected a positive order ID")
			}
			return h.mcpWrite(ctx, args.liveMCPConfirmation, biz.RemoteCommand{Action: biz.RemoteActionCloseOrder, OrderID: args.OrderID})
		})
	mcp.Register(r, "close_all_orders", "Close all active bot orders for the selected account", mcp.Trade,
		func(ctx context.Context, args liveMCPConfirmation, _ *mcp.Source) (any, error) {
			return h.mcpWrite(ctx, args, biz.RemoteCommand{Action: biz.RemoteActionCloseOrder, All: true})
		})
	mcp.Register(r, "force_enter", "Submit a manual entry through an active strategy task", mcp.Trade,
		func(ctx context.Context, args liveMCPEntry, _ *mcp.Source) (any, error) {
			if args.Side != "long" && args.Side != "short" || args.Cost <= 0 || args.Limit < 0 || args.StopLoss < 0 {
				return nil, liveToolError("validation", "entry", "provide a long or short side, positive cost, and nonnegative limit and stop loss")
			}
			return h.mcpWrite(ctx, args.liveMCPConfirmation, biz.RemoteCommand{
				Action: biz.RemoteActionForceEnter, Job: args.RemoteJobID,
				Entry: biz.RemoteEntry{Side: args.Side, Cost: args.Cost, Limit: args.Limit, StopLoss: args.StopLoss},
			})
		})
	mcp.Register(r, "set_job_params", "Set declared numeric parameters on one active strategy task", mcp.Trade,
		func(ctx context.Context, args liveMCPJobParams, _ *mcp.Source) (any, error) {
			if len(args.Params) == 0 {
				return nil, liveToolError("validation", "params", "at least one parameter is required")
			}
			params := make(map[string]float64, len(args.Params))
			for name, value := range args.Params {
				if value == nil {
					return nil, liveToolError("validation", "params", "strategy parameter values must be numeric")
				}
				params[name] = *value
			}
			return h.mcpWrite(ctx, args.liveMCPConfirmation, biz.RemoteCommand{
				Action: biz.RemoteActionSetJobParams, Job: args.RemoteJobID, Params: params,
			})
		})
	mcp.Register(r, "set_job_enabled", "Pause or resume new entries for a strategy task", mcp.Trade,
		func(ctx context.Context, args liveMCPJobEnabled, _ *mcp.Source) (any, error) {
			return h.mcpWrite(ctx, args.liveMCPConfirmation, biz.RemoteCommand{
				Action: biz.RemoteActionSetJobEnabled, Job: args.RemoteJobID, Enable: args.Enabled,
			})
		})
}

func (h *apiHandlers) mcpWrite(ctx context.Context, confirmation liveMCPConfirmation, cmd biz.RemoteCommand) (any, error) {
	identity, err := mcpIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if confirmation.Confirm {
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm", Reason: "approve through the dashboard"}
	}
	if !validApprovalKey(confirmation.IdempotencyKey) {
		return nil, liveToolError("validation", "idempotency_key", "provide a key up to 128 bytes without whitespace or control characters")
	}
	a := h.approvals
	if core.KillSwitchTripped() {
		return nil, liveToolError("authorization", "kill_switch", "kill switch tripped: agent writes are stopped until an admin resets it")
	}
	if !h.approvalEnvOK() || a.blocked() {
		return nil, liveToolError("authorization", "action", "approvals are disabled or blocked for this account")
	}
	now := time.Now()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, liveToolError("execution", "action", "approval ID unavailable")
	}
	record := approvalRecord{ID: hex.EncodeToString(id[:]), Node: a.policy.Node, Account: identity.account,
		Applicant: identity.user, Actor: identity.actor, IdempotencyKey: confirmation.IdempotencyKey, Status: "pending",
		Action: cmd.Action, CreatedAtMS: now.UnixMilli(), ExpiresAtMS: now.Add(approvalTTL).UnixMilli()}
	switch cmd.Action {
	case biz.RemoteActionCloseOrder:
		record.Command = approvalCommand{OrderID: cmd.OrderID, All: cmd.All}
		if cmd.All {
			record.Action = "close_all_orders"
		}
	case biz.RemoteActionForceEnter:
		record.Command = approvalCommand{Job: &cmd.Job, Entry: &cmd.Entry}
	case biz.RemoteActionSetJobParams:
		record.Command = approvalCommand{Job: &cmd.Job, Params: cmd.Params}
	case biz.RemoteActionSetJobEnabled:
		record.Command = approvalCommand{Job: &cmd.Job, Enable: cmd.Enable}
		record.Action = "disable_job"
		if cmd.Enable {
			record.Action = "enable_job"
		}
	case biz.RemoteActionSetEntryPause:
		record.Command = approvalCommand{Enable: cmd.Enable, DisableHours: cmd.DisableHours}
		record.Action = "pause_entries"
		if cmd.Enable {
			record.Action = "resume_entries"
		}
	}
	rule := h.approvalRule(record)
	if rule == nil {
		return nil, liveToolError("authorization", "action", "action is not allowlisted for this principal and account")
	}
	record.Fingerprint = approvalFingerprint(record.Action, record.Command)
	if record.Fingerprint == "" {
		return nil, liveToolError("validation", "action", "invalid command parameters")
	}
	if paused := h.principalPaused(record); paused != "" {
		return nil, liveToolError("authorization", "principal", "paused: unresolved approval "+paused+" needs admin verification")
	}
	prior, err := a.store.getByKey(record)
	if err == nil {
		if prior.Fingerprint != record.Fingerprint {
			return nil, liveToolError("conflict", "idempotency_key", "key already used with different parameters")
		}
		return a.mcpPreview(prior), nil
	}
	if !errors.Is(err, errApprovalNotFound) {
		return nil, liveToolError("execution", "action", "approval journal unavailable")
	}
	preview, previewErr := h.readApprovalPreview(record)
	if previewErr != nil {
		return nil, previewErr
	}
	if violation := approvalViolation(rule, record.Action, preview, now); violation != "" {
		record.Preview = preview
		h.notifyApproval("rule_limit", record, "refused: "+violation)
		return nil, liveToolError("authorization", "targets", "target is not allowlisted or exceeds the rule limits ("+violation+")")
	}
	record.Preview = preview
	candidateID := record.ID
	record, err = a.store.create(record, approvalWindow, rule.MaxCalls, 10)
	switch {
	case errors.Is(err, errApprovalLimit):
		return nil, liveToolError("rate_limit", "action", "approval request limit reached")
	case errors.Is(err, errApprovalConflict):
		return nil, liveToolError("conflict", "idempotency_key", "key already used with different parameters")
	case err != nil:
		return nil, liveToolError("execution", "action", "approval journal unavailable")
	}
	if record.ID == candidateID {
		h.notifyApproval("requested", record, "waiting for an admin; expires in 2 minutes")
	}
	return a.mcpPreview(record), nil
}

func (a *liveApprovals) mcpPreview(r approvalRecord) map[string]any {
	return map[string]any{"account": r.Account, "node": r.Node, "action": r.Action, "confirmation_required": true,
		"approval_id": r.ID, "approval_url": "/dash/approvals?id=" + r.ID, "expires_at_ms": r.ExpiresAtMS,
		"preview": r.Preview, "status": a.view(r)["status"]}
}
