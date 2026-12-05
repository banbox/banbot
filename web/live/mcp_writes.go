package live

import (
	"context"
	"math"
	"strings"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
)

type liveMCPConfirmation struct {
	IdempotencyKey string `json:"idempotency_key" jsonschema:"Required for preview and execution. Reuse the same key when retrying a confirmed call."`
	Confirm        bool   `json:"confirm,omitempty" jsonschema:"Set true only with human approval. Omit to return the impact preview."`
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
	if key := confirmation.IdempotencyKey; strings.TrimSpace(key) == "" || len(key) > 128 {
		return nil, liveToolError("validation", "idempotency_key", "provide a nonblank key up to 128 bytes")
	}
	cmd.Source, cmd.Actor, cmd.Account = biz.RemoteSourceMCP, identity.actor, identity.account
	cmd.Principal = identity.user
	cmd.Idempotency, cmd.Confirmed = confirmation.IdempotencyKey, confirmation.Confirm
	if cmd.Action == biz.RemoteActionCloseOrder {
		if err := h.requireDashboardOrderManager(cmd.Account); err != nil {
			return nil, mcpCommandError(err, nil)
		}
	}
	if !cmd.Confirmed {
		return h.mcpPreview(cmd)
	}
	var result *biz.RemoteCommandResult
	var commandErr *errs.Error
	if cmd.Action == biz.RemoteActionCloseOrder {
		result, commandErr = h.remote.CloseOrders(cmd)
	} else {
		result, commandErr = h.remote.Run(cmd)
	}
	if commandErr != nil {
		return nil, mcpCommandError(commandErr, result)
	}
	return map[string]any{
		"account": cmd.Account, "confirmed": true, "idempotent": result.Idempotent, "submitted": result.Submitted,
		"close_count": result.CloseNum, "failed_count": result.FailNum, "entry_until_ms": result.UntilMS,
	}, nil
}

func mcpCommandError(err *errs.Error, result *biz.RemoteCommandResult) *mcp.ToolError {
	failure := &mcp.ToolError{Code: mcp.CodeInternal, Stage: "execution", Field: "action", Reason: "remote command failed"}
	switch err.Code {
	case core.ErrOutOfResource:
		switch err.Message() {
		case "remote command already in progress":
			failure.Code, failure.Stage, failure.Reason = mcp.CodeInProgress, "execution", "remote command already in progress"
			failure.Retryable, failure.RetryAfterMS = true, 1000
		case "remote command rate limited":
			failure.Code, failure.Stage, failure.Reason = mcp.CodeRateLimited, "rate_limit", "remote command rate limited"
			failure.Retryable, failure.RetryAfterMS = true, 1000
		default:
			failure.Code, failure.Reason = mcp.CodeUnavailable, "remote command resources unavailable"
		}
	case errs.CodeParamInvalid, errs.CodeParamRequired:
		msg := err.Message()
		switch {
		case msg == "idempotency key already used with a different payload":
			failure.Code, failure.Stage, failure.Reason = mcp.CodeConflict, "conflict", msg
		case strings.HasPrefix(msg, "account no trade permission:"):
			failure.Code, failure.Stage, failure.Reason = mcp.CodeForbidden, "authorization", "account has no trade permission"
		case strings.HasPrefix(msg, "robot is read-only:"):
			failure.Code, failure.Stage, failure.Reason = mcp.CodeForbidden, "authorization", "robot is read-only: no order manager"
		case strings.HasPrefix(msg, "account invalid:"):
			failure.Code, failure.Stage, failure.Reason = mcp.CodeForbidden, "authorization", "account is unavailable"
		case strings.HasPrefix(msg, "order not found:"):
			failure.Code, failure.Stage, failure.Reason = mcp.CodeNotFound, "lookup", "order not found"
		case msg == "strategy task is not available" || msg == "strategy task is no longer active":
			failure.Code, failure.Stage, failure.Reason = mcp.CodeNotFound, "lookup", msg
		case msg == "strategy task is disabled by its runtime policy":
			failure.Code, failure.Stage, failure.Reason = mcp.CodeForbidden, "authorization", msg
		case msg == "strategy task is paused or no longer active" || msg == "strategy task or account is paused or not ready for entry":
			failure.Code, failure.Stage, failure.Reason = mcp.CodeConflict, "conflict", msg
		default:
			failure.Code, failure.Stage, failure.Reason = mcp.CodeInvalidArgument, "validation", "invalid remote command arguments"
		}
	case errs.CodeOrderNotFound, errs.CodeDataNotFound:
		failure.Code, failure.Stage, failure.Reason = mcp.CodeNotFound, "lookup", "remote command target not found"
	case errs.CodeForbidden, errs.CodeUnauthorized, errs.CodeNoTrade, errs.CodeAccountRestricted, core.ErrAuthFail:
		failure.Code, failure.Stage, failure.Reason = mcp.CodeForbidden, "authorization", "remote command access denied"
	case errs.CodeDuplicateRequest, errs.CodeNoChange, errs.CodeOrderNotCancelable, errs.CodePositionModeConflict:
		failure.Code, failure.Stage, failure.Reason = mcp.CodeConflict, "conflict", "remote command conflicts with current state"
	case errs.CodeRateLimit:
		failure.Code, failure.Stage, failure.Reason = mcp.CodeRateLimited, "rate_limit", "upstream rate limit"
	case core.ErrBadConfig:
		failure.Code, failure.Reason = mcp.CodeUnavailable, "remote command runtime is unavailable"
		if err.Message() == errNoOrderManager {
			failure.Reason = errNoOrderManager
		}
	case core.ErrRunTime, errs.CodeRunTime, core.ErrDbConnFail, core.ErrDbReadFail, core.ErrExgNotInit,
		core.ErrTimeout, core.ErrNetTimeout, core.ErrNetConnect, errs.CodeNetFail, errs.CodeConnectFail,
		errs.CodeTimeout, errs.CodeShutdown, errs.CodeSystemBusy, errs.CodeExecutionUnknown:
		failure.Code, failure.Reason = mcp.CodeUnavailable, "remote command runtime is unavailable"
	}
	if result != nil {
		failure.Retryable, failure.RetryAfterMS = false, 0
		failure.Details = map[string]any{
			"confirmed": true, "idempotent": result.Idempotent, "submitted": result.Submitted,
			"close_count": result.CloseNum, "failed_count": result.FailNum, "entry_until_ms": result.UntilMS,
		}
	}
	return failure
}

func (h *apiHandlers) mcpPreview(cmd biz.RemoteCommand) (any, error) {
	cfg := h.configView()
	if cfg == nil || cfg.Accounts[cmd.Account] == nil {
		return nil, liveToolError("authorization", "account", "account is unavailable")
	}
	if cfg.Accounts[cmd.Account].NoTrade {
		return nil, liveToolError("authorization", "account", "account has no trade permission")
	}
	if cmd.Action != biz.RemoteActionCloseOrder && !h.remote.CanOperate(cmd.Account) {
		return nil, liveToolError("authorization", "account", "robot is read-only: no order manager")
	}
	preview := map[string]any{
		"account": cmd.Account, "confirmation_required": true, "idempotency_key": cmd.Idempotency,
		"action": cmd.Action, "order_count": 0, "notional": 0.0,
	}
	switch cmd.Action {
	case biz.RemoteActionCloseOrder:
		count, notional, err := h.mcpCloseImpact(cmd)
		if err != nil {
			return nil, mcpCommandError(err, nil)
		}
		if cmd.All {
			preview["action"] = "close_all_orders"
		} else {
			preview["order_id"] = cmd.OrderID
		}
		preview["order_count"], preview["notional"] = count, notional
	case biz.RemoteActionForceEnter:
		preview["job"], preview["entry"] = cmd.Job, cmd.Entry
		preview["order_count"], preview["notional"] = 1, map[string]float64{cmd.Job.Pair: cmd.Entry.Cost}
	case biz.RemoteActionSetJobParams:
		preview["job"], preview["params"] = cmd.Job, cmd.Params
	case biz.RemoteActionSetJobEnabled:
		preview["job"], preview["enabled"] = cmd.Job, cmd.Enable
	case biz.RemoteActionSetEntryPause:
		preview["action"], preview["enabled"], preview["disable_hours"] = "set_trading_switch", cmd.Enable, cmd.DisableHours
	}
	return preview, nil
}

func (h *apiHandlers) mcpCloseImpact(cmd biz.RemoteCommand) (int, map[string]float64, *errs.Error) {
	count := 0
	notional := make(map[string]float64)
	add := func(order *ormo.InOutOrder) {
		if order == nil || order.IOrder == nil || order.Status >= ormo.InOutStatusFullExit || !cmd.All && order.ID != cmd.OrderID {
			return
		}
		count++
		if order.Enter == nil {
			return
		}
		qty := order.Enter.Filled
		if order.Exit != nil {
			qty -= order.Exit.Filled
		}
		price := h.price(order.Symbol)
		if price <= 0 {
			price = order.Enter.Average
		}
		if price <= 0 {
			price = order.InitPrice
		}
		value := max(qty, 0) * price
		if value >= 0 && !math.IsInf(value, 0) {
			notional[order.Symbol] += value
		}
	}
	if h.runtime() {
		orders, lock := h.openOrders(cmd.Account)
		if lock == nil {
			return 0, nil, errs.NewMsg(core.ErrBadConfig, "runtime orders are required")
		}
		lock.Lock()
		for _, order := range orders {
			add(order)
		}
		lock.Unlock()
	} else {
		orders, err := biz.FindOpenOrders(cmd.Account, cmd.OrderID)
		if err != nil {
			return 0, nil, err
		}
		for _, order := range orders {
			add(order)
		}
	}
	if !cmd.All && count == 0 {
		return 0, nil, errs.NewMsg(errs.CodeParamInvalid, "order not found: %d", cmd.OrderID)
	}
	return count, notional, nil
}
