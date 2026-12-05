package live

import (
	"context"
	"errors"
	"math"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

const liveDiagnosticPageLimit = 200

func (h *apiHandlers) registerMCPDiagnostics(r *mcp.Registry) {
	registerLiveRead(r, "get_order_lifecycle", "Read a page of recorded lifecycle events for a bot order", h.mcpOrderLifecycle)
	registerLiveRead(r, "get_shutdown_progress", "Read current and previous robot and execution-owner shutdown events", h.mcpShutdownProgress)
	registerLiveRead(r, "get_factor_state", "Read factor ledger positions and pair state for the selected account", h.mcpFactorDetails)
	registerLiveRead(r, "get_order_detail", "Read one bot order for the selected account", h.mcpOrderDetail)
	registerLiveRead(r, "get_trade_diagnostics", "Read holding-duration buckets and realized drawdowns for closed bot orders", h.mcpTradeDiagnostics)
	registerLiveRead(r, "query_audit", "Read the latest account-scoped remote action audit records", h.mcpAudit)
}

type liveMCPOrderID struct {
	OrderID int64 `json:"order_id"`
}

type liveMCPDiagnosticPage struct {
	Offset int `json:"offset,omitempty" jsonschema:"Zero-based offset from source.next_cursor"`
	Limit  int `json:"limit,omitempty" jsonschema:"Maximum rows, 1 to 200, default 50"`
}

func (p liveMCPDiagnosticPage) limit() (int, error) {
	if p.Offset < 0 || p.Limit < 0 || p.Limit > liveDiagnosticPageLimit {
		return 0, liveToolError("validation", "pagination", "offset must be nonnegative and limit must be 1 to 200")
	}
	if p.Limit == 0 {
		return 50, nil
	}
	return p.Limit, nil
}

func liveDiagnosticPage[T any](rows []T, offset, limit int, source *mcp.Source) []T {
	start := min(offset, len(rows))
	end := start + min(limit, len(rows)-start)
	if end < len(rows) {
		source.NextCursor = end
	}
	if start == end {
		return []T{}
	}
	return rows[start:end]
}

func liveDiagnosticError(code, stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Code: code, Stage: stage, Field: field, Reason: reason}
}

func (h *apiHandlers) mcpOrderDetail(ctx context.Context, account string, args liveMCPOrderID, source *mcp.Source) (any, error) {
	if args.OrderID <= 0 || args.OrderID >= int64(math.MaxInt) {
		return nil, liveToolError("validation", "order_id", "invalid order ID")
	}
	order, err := h.readOrderDetail(ctx, account, int(args.OrderID))
	switch {
	case errors.Is(err, fiber.ErrNotFound):
		return nil, liveDiagnosticError(mcp.CodeNotFound, "lookup", "order_id", "order not found")
	case err != nil:
		return nil, liveDiagnosticError(mcp.CodeUnavailable, "execution", "order_id", "order history unavailable")
	}
	main := *order.IOrder
	main.Info = ""
	safe := botOrder{InOutOrder: &ormo.InOutOrder{IOrder: &main, Enter: order.Enter, Exit: order.Exit}, CurPrice: order.CurPrice}
	if main.TaskID > 0 {
		source.TaskID = &main.TaskID
	}
	return map[string]any{"data": safe}, nil
}

type liveMCPLifecycleArgs struct {
	liveMCPOrderID
	liveMCPDiagnosticPage
}

func (h *apiHandlers) mcpOrderLifecycle(ctx context.Context, account string, args liveMCPLifecycleArgs, source *mcp.Source) (any, error) {
	if args.OrderID <= 0 {
		return nil, liveToolError("validation", "order_id", "expected a positive order ID")
	}
	limit, err := args.limit()
	if err != nil {
		return nil, err
	}
	missing := liveDiagnosticError(mcp.CodeNotFound, "lookup", "order_id", "order lifecycle is unavailable for this order")
	if !h.runtime() || h.deps.Trading == nil {
		return nil, missing
	}
	manager, ok := h.deps.Trading.OrderManager(account).(*biz.HubOrderMgr)
	if !ok || manager == nil {
		return nil, missing
	}
	ctx, cancel := context.WithTimeout(ctx, execution.OrderLifecycleTimeout)
	defer cancel()
	order, lot, archiveKey, err := h.lookupLifecycleOrder(ctx, account, args.OrderID)
	if errors.Is(err, fiber.ErrNotFound) {
		return nil, missing
	}
	if err != nil {
		return nil, liveDiagnosticError(mcp.CodeUnavailable, "execution", "order_id", "order history unavailable")
	}
	result, err := manager.ReadOrderLifecycle(ctx, order, lot, archiveKey)
	switch {
	case errors.Is(err, execution.ErrOrderLifecycleUnavailable):
		return nil, missing
	case errors.Is(err, execution.ErrOrderLifecycleLimit):
		return nil, liveDiagnosticError(mcp.CodeUnavailable, "execution", "order_id", "order lifecycle exceeds the recorded event limit")
	case err != nil:
		return nil, liveDiagnosticError(mcp.CodeUnavailable, "execution", "order_id", "order lifecycle unavailable")
	}
	if order.TaskID > 0 {
		source.TaskID = &order.TaskID
	}
	result.Events = liveDiagnosticPage(result.Events, args.Offset, limit, source)
	return result, nil
}

func (h *apiHandlers) mcpShutdownProgress(ctx context.Context, account string, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
	return h.readShutdownProgress(ctx, account), nil
}

func (h *apiHandlers) mcpFactorDetails(ctx context.Context, account string, page liveMCPDiagnosticPage, source *mcp.Source) (any, error) {
	limit, err := page.limit()
	if err != nil {
		return nil, err
	}
	state, err := h.readFactorDetails(ctx, account)
	if err != nil {
		return nil, liveDiagnosticError(mcp.CodeForbidden, "authorization", "account", "factor state is unavailable for this account")
	}
	// Page positions first, then individual model pairs. A strategy with no
	// pairs takes one slot so its availability can still be reported.
	positionCount := len(state.Positions)
	state.Positions = liveDiagnosticPage(state.Positions, page.Offset, limit, source)
	offset, remaining := max(0, page.Offset-positionCount), limit-len(state.Positions)
	pairStates := make([]runner.DashboardStrategyPairs, 0)
	for _, strategy := range state.PairStates {
		count := max(1, len(strategy.Pairs))
		if offset >= count {
			offset -= count
			continue
		}
		if remaining == 0 {
			if source.NextCursor == nil {
				source.NextCursor = page.Offset + limit
			}
			break
		}
		take := min(remaining, count-offset)
		if len(strategy.Pairs) > 0 {
			strategy.Pairs = strategy.Pairs[offset : offset+take]
		}
		pairStates = append(pairStates, strategy)
		remaining -= take
		if offset+take < count {
			source.NextCursor = page.Offset + limit
			break
		}
		offset = 0
	}
	state.PairStates = pairStates
	return state, nil
}

type liveMCPTradeDiagnosticArgs struct {
	StartMS   int64    `json:"start_ms,omitempty"`
	EndMS     int64    `json:"end_ms,omitempty"`
	Symbols   []string `json:"symbols,omitempty"`
	Strategy  string   `json:"strategy,omitempty"`
	Timeframe string   `json:"timeframe,omitempty"`
	Side      string   `json:"side,omitempty" jsonschema:"long or short"`
	EnterTag  string   `json:"enter_tag,omitempty"`
	ExitTag   string   `json:"exit_tag,omitempty"`
}

func (h *apiHandlers) mcpTradeDiagnostics(_ context.Context, account string, args liveMCPTradeDiagnosticArgs, source *mcp.Source) (any, error) {
	if args.StartMS < 0 || args.EndMS < 0 || args.EndMS > 0 && args.EndMS <= args.StartMS || len(args.Symbols) > 100 {
		return nil, liveToolError("validation", "range", "provide a valid time range and at most 100 symbols")
	}
	query := ormo.GetOrdersArgs{
		TaskID: h.taskID(account), Status: 2, Limit: maxSummaryOrders + 1,
		Strategy: args.Strategy, EnterTag: args.EnterTag, ExitTag: args.ExitTag,
		CloseAfter: args.StartMS, CloseBefore: args.EndMS, TimeFrame: args.Timeframe, Pairs: args.Symbols,
	}
	switch args.Side {
	case "":
	case "long":
		query.Dirt = core.OdDirtLong
	case "short":
		query.Dirt = core.OdDirtShort
	default:
		return nil, liveToolError("validation", "side", "expected long or short")
	}
	if args.StartMS > 0 {
		source.StartMS = &args.StartMS
	}
	if args.EndMS > 0 {
		source.EndMS = &args.EndMS
	}
	if query.TaskID <= 0 {
		return map[string]any{"data": ormo.SummarizeTrades(nil)}, nil
	}
	source.TaskID = &query.TaskID
	orders, err := h.tradeSummaryOrders(query)
	if err != nil {
		return nil, liveDiagnosticError(mcp.CodeUnavailable, "execution", "orders", "order history unavailable")
	}
	if len(orders) > maxSummaryOrders {
		return nil, liveToolError("validation", "range", "narrow the date range to at most 10000 closed orders")
	}
	return map[string]any{"data": ormo.SummarizeTrades(orders)}, nil
}

type liveMCPAuditArgs struct {
	liveMCPDiagnosticPage
	Source string `json:"source,omitempty"`
	Action string `json:"action,omitempty"`
}

func (h *apiHandlers) mcpAudit(_ context.Context, account string, args liveMCPAuditArgs, source *mcp.Source) (any, error) {
	limit, err := args.limit()
	if err != nil {
		return nil, err
	}
	if args.Offset >= liveDiagnosticPageLimit {
		return nil, liveToolError("validation", "offset", "offset must be within the newest 200 matching records")
	}
	records, err := h.remote.RemoteAudit(biz.RemoteAuditFilter{
		Account: account, Source: args.Source, Action: args.Action, Limit: liveDiagnosticPageLimit,
	})
	if err != nil {
		return nil, liveDiagnosticError(mcp.CodeUnavailable, "execution", "audit", "remote audit unavailable")
	}
	records = liveDiagnosticPage(records, args.Offset, limit, source)
	type auditRecord struct {
		biz.RemoteAuditRecord
		Actor string `json:"actor,omitempty"`
	}
	safe := make([]auditRecord, 0, len(records))
	for _, record := range records {
		// Actor can contain client-supplied headers or private IP addresses.
		record.Actor = ""
		// Approval details are scoped to the applicant and dashboard admins.
		record.ApprovalID = ""
		safe = append(safe, auditRecord{RemoteAuditRecord: record})
	}
	return map[string]any{"records": safe}, nil
}
