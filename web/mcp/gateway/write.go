package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

// The gateway only forwards requests for approvals. Approving, rejecting, executing and resetting
// the kill switch stay on the robot and are not part of this closed set.
var writeTools = []string{
	"set_trading_switch", "close_order", "close_all_orders", "force_enter", "set_job_params", "set_job_enabled",
	"propose_script_preauth", "trip_kill_switch",
}

// writeReads read the caller's own approval operations and are allowed with any write grant.
var writeReads = []string{"get_operation", "list_operations"}

const writeCallTimeout = 10 * time.Second

// IsWriteAction reports whether name may be granted for forwarding through the gateway.
func IsWriteAction(name string) bool {
	return slices.Contains(writeTools, name) || slices.Contains(writeReads, name)
}

// WriteActions lists every forwardable action name.
func WriteActions() []string { return append(slices.Clone(writeTools), writeReads...) }

func (t tokenRecord) writeAllowed(nodeID, tool string) bool {
	actions := t.WriteActions[nodeID]
	if slices.Contains(writeReads, tool) {
		return len(actions) > 0
	}
	return slices.Contains(actions, tool)
}

type confirmation struct {
	IdempotencyKey string `json:"idempotency_key" jsonschema:"Stable key for requesting this approval. Reuse only for the same action and parameters."`
	Confirm        bool   `json:"confirm,omitempty" jsonschema:"Must be omitted. Approval is given by an administrator in the robot dashboard, never through the gateway."`
}

type jobID struct {
	Pair     string `json:"pair"`
	TF       string `json:"tf"`
	Strategy string `json:"strategy"`
}

type switchArgs struct {
	confirmation
	Enabled      bool `json:"enabled"`
	DisableHours int  `json:"disable_hours,omitempty"`
}

type closeArgs struct {
	confirmation
	OrderID int64 `json:"order_id"`
}

type entryArgs struct {
	confirmation
	jobID
	Side     string  `json:"side" jsonschema:"long or short"`
	Cost     float64 `json:"cost"`
	Limit    float64 `json:"limit,omitempty"`
	StopLoss float64 `json:"stop_loss,omitempty"`
}

type paramsArgs struct {
	confirmation
	jobID
	Params map[string]*float64 `json:"params"`
}

type enabledArgs struct {
	confirmation
	jobID
	Enabled bool `json:"enabled"`
}

type preauthArgs struct {
	confirmation
	Arguments map[string]any `json:"arguments" jsonschema:"Arguments of the robot's propose_script_preauth tool, forwarded unchanged"`
}

type killArgs struct {
	Reason string `json:"reason,omitempty" jsonschema:"Why new Agent-driven writes must stop on this robot"`
}

func registerWriteTools(g *Gateway, r *mcp.Registry) {
	const target = " The node and account come from list_nodes. This only files an approval request on the robot; an administrator must approve it in that robot's dashboard. "
	mcp.Register(r, "set_trading_switch", "Request resuming new entries or pausing them for 1 to 168 hours."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			switchArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "set_trading_switch", a.switchArgs, a.Confirm)
		})
	mcp.Register(r, "close_order", "Request closing a single bot order by ID."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			closeArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "close_order", a.closeArgs, a.Confirm)
		})
	mcp.Register(r, "close_all_orders", "Request closing every active bot order of the account."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			confirmation
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "close_all_orders", a.confirmation, a.Confirm)
		})
	mcp.Register(r, "force_enter", "Request a manual entry through an active strategy task."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			entryArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "force_enter", a.entryArgs, a.Confirm)
		})
	mcp.Register(r, "set_job_params", "Request new numeric parameters on one active strategy task."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			paramsArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "set_job_params", a.paramsArgs, a.Confirm)
		})
	mcp.Register(r, "set_job_enabled", "Request pausing or resuming new entries for a strategy task."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			enabledArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "set_job_enabled", a.enabledArgs, a.Confirm)
		})
	mcp.Register(r, "propose_script_preauth", "Request a script pre-authorization on the robot."+target, mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			preauthArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "propose_script_preauth", a.Arguments, a.Confirm)
		})
	mcp.Register(r, "trip_kill_switch", "Immediately stop new Agent-driven writes on one robot (self protection). Resetting it is only possible on the robot."+
		" The node and account come from list_nodes.", mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			killArgs
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "trip_kill_switch", a.killArgs, false)
		})
	mcp.Register(r, "get_operation", "Read one of your own approval requests on a robot by ID. The node comes from list_nodes.", mcp.Operate,
		func(ctx context.Context, a struct {
			targetArgs
			ID string `json:"id"`
		}, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a.targetArgs, "get_operation", struct {
				ID string `json:"id"`
			}{a.ID}, false)
		})
	mcp.Register(r, "list_operations", "List your recent approval requests on a robot. The node comes from list_nodes.", mcp.Operate,
		func(ctx context.Context, a targetArgs, _ *mcp.Source) (any, error) {
			return g.forwardWrite(ctx, a, "list_operations", struct{}{}, false)
		})
}

func (g *Gateway) forwardWrite(ctx context.Context, target targetArgs, tool string, inner any, confirm bool) (any, error) {
	if confirm {
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "confirmation", Field: "confirm", Reason: "approve through the robot dashboard"}
	}
	token, _ := ctx.Value(principalKey{}).(tokenRecord)
	if !ValidIdentity(target.Node) || !token.writeAllowed(target.Node, tool) {
		return nil, toolError("authorization", "action", "write action is not granted for this node")
	}
	n, _, err := g.authorize(ctx, target)
	if err != nil {
		return nil, err
	}
	if n.link == nil || !slices.Contains(n.link.writeActions, tool) && !slices.Contains(writeReads, tool) {
		return nil, toolError("authorization", "action", "node does not accept this write action")
	}
	raw, err := json.Marshal(inner)
	if err != nil || len(raw) > maxNodeRequest {
		return nil, toolError("validation", "arguments", "invalid write arguments")
	}
	return n.write(ctx, token, target.Account, tool, raw)
}

const approvalNotice = "The request is pending. Ask an administrator to approve it in this robot's dashboard; " +
	"the gateway cannot approve, reject or execute it."

// write forwards one approval-request call. Replies are never cached.
func (n *node) write(ctx context.Context, token tokenRecord, account, tool string, args json.RawMessage) (any, error) {
	select {
	case n.slots <- struct{}{}:
		defer func() { <-n.slots }()
	default:
		return nil, nodeBusy()
	}
	ctx, cancel := context.WithTimeout(ctx, writeCallTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	rep, err := n.link.call(ctx, Frame{Type: FrameReq, Name: tool, Arguments: args, Subject: token.Subject, Account: account,
		Write: true, Deadline: deadlineText(deadline)})
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			e := retryableUnavailable("timeout", "node did not answer in time; retry with the same idempotency_key")
			return nil, e
		}
		return nil, unavailable()
	}
	switch rep.status {
	case 200:
	case 400, 413:
		return nil, toolError("validation", "arguments", "node rejected the request")
	case 401, 403:
		return nil, toolError("authorization", "action", "node denied the request")
	case 409:
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "replay", Field: "request", Reason: "node rejected a replayed request"}
	case 429:
		return nil, nodeBusy()
	default:
		return nil, unavailable()
	}
	var result struct {
		Data  json.RawMessage `json:"data"`
		Error *mcp.ToolError  `json:"error"`
	}
	if len(rep.body) > maxNodeResponse || json.Unmarshal(rep.body, &result) != nil {
		return nil, unavailable()
	}
	if result.Error != nil {
		return nil, writeFailure(result.Error)
	}
	data := rewriteApproval(result.Data, n.link.dashboardURL)
	return map[string]any{"node": n.id, "account": account, "data": data}, nil
}

// writeFailure keeps the robot's approval verdict readable but drops unbounded detail.
func writeFailure(e *mcp.ToolError) *mcp.ToolError {
	out := &mcp.ToolError{Code: e.Code, Stage: clip(e.Stage, 32), Field: clip(e.Field, 32), Reason: clip(e.Reason, 200),
		Retryable: e.Retryable, RetryAfterMS: e.RetryAfterMS}
	if out.Code == "" {
		out.Code = mcp.CodeInternal
	}
	return out
}

func clip(s string, n int) string {
	if len(s) > n {
		return strings.ToValidUTF8(s[:n], "")
	}
	return s
}

// rewriteApproval points a relative approval_url at the robot's dashboard and adds the approver hint.
func rewriteApproval(data json.RawMessage, dashboard string) any {
	var obj map[string]any
	if json.Unmarshal(data, &obj) != nil || obj == nil {
		var any any
		_ = json.Unmarshal(data, &any)
		return any
	}
	if path, ok := obj["approval_url"].(string); ok {
		if dashboard != "" && strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "//") {
			obj["approval_url"] = strings.TrimRight(dashboard, "/") + path
		} else {
			delete(obj, "approval_url")
		}
		obj["approval_notice"] = approvalNotice
	}
	return obj
}
