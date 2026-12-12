package live

import (
	"context"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
)

func liveToolError(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}

type liveMCPEmpty struct{}

func registerLiveRead[Args any](registry *mcp.Registry, name, description string, read func(context.Context, string, Args, *mcp.Source) (any, error)) {
	mcp.Register(registry, name, description, mcp.Read, func(ctx context.Context, args Args, source *mcp.Source) (any, error) {
		identity, err := mcpIdentity(ctx)
		if err != nil {
			return nil, err
		}
		return read(ctx, identity.Account, args, source)
	})
}

func liveAccountRead[T any](read func(string) (T, error)) func(context.Context, string, liveMCPEmpty, *mcp.Source) (any, error) {
	return func(_ context.Context, account string, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
		return read(account)
	}
}

func liveContextRead[T any](read func(context.Context, string) (T, error)) func(context.Context, string, liveMCPEmpty, *mcp.Source) (any, error) {
	return func(ctx context.Context, account string, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
		return read(ctx, account)
	}
}

func (h *apiHandlers) liveMCPRegistry(market *dashboardMarket) *mcp.Registry {
	location, _ := h.displayLocation("")
	r := mcp.NewRegistry(core.Version, location.String())
	r.SetServerName(mcp.LiveServerName(h.liveServerLabel()))
	op.MCP(r, withMarket(market, h.dashboardOps()...)...)
	op.MCP(r, op.WithAccount(h.riskSummaryOp())...)
	op.MCP(r, op.WithAccount(h.approvalRulesOp())...)
	h.registerMCPInspection(r)
	op.MCP(r, op.WithAccount(h.toolOps()...)...)
	mcp.RegisterPrompt(r, "readonly_inspection", "Inspect the selected live account using read-only tools",
		"Inspect the authenticated live account using read-only tools. Start with get_exec_status and get_risk_summary. "+
			"Use get_shutdown_progress and get_factor_state for runtime details, get_order_detail and get_order_lifecycle for a specific bot order, "+
			"and get_trade_diagnostics and query_audit for closed-order statistics and remote actions. "+
			"Use get_inspect_result for the latest inspector snapshot and list_operations to find your approval IDs for get_operation. "+
			"Pass source.next_cursor as cursor to continue a page. Report the account scope, any missing or unavailable evidence, and the tools used. "+
			"Do not call write tools or infer that an unavailable lifecycle means the order never existed.", mcp.Read)
	h.registerMCPWrites(r)
	h.registerMCPScripts(r)
	h.registerMCPCoverage(r)
	// The gateway forwards what the robot registers: reads must all exist, writes depend on the configuration.
	contract := gateway.NewContract()
	if missing := r.Expose(mcp.ExposeGateway, contract.AccountReads()...); len(missing) > 0 {
		panic("gateway account reads are not registered: " + strings.Join(missing, ", "))
	}
	r.Expose(mcp.ExposeGatewayWrite, contract.WriteActions()...)
	r.LabelDescriptions("[live]")
	return r
}

// liveServerLabel names the single-robot MCP server after its bound account.
func (h *apiHandlers) liveServerLabel() string {
	return h.deps.DefaultAccount
}
