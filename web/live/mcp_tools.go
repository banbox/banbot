package live

import (
	"context"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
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
	registerLiveRead(r, "get_config", "Read the credential-free operational configuration for the selected account", liveAccountRead(h.mcpConfig))
	op.MCP(r, withMarket(market, h.dashboardOps()...)...)
	op.MCP(r, op.WithAccount(h.riskSummaryOp())...)
	registerLiveRead(r, "query_series", "Read a page of raw time-series values, including custom fields and nulls", h.mcpQuerySeries)
	h.registerMCPApprovalRules(r)
	h.registerMCPInspection(r)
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
	if missing := r.Expose(mcp.ExposeGateway, gateway.AccountReads()...); len(missing) > 0 {
		panic("gateway account reads are not registered: " + strings.Join(missing, ", "))
	}
	r.Expose(mcp.ExposeGatewayWrite, gateway.WriteActions()...)
	r.LabelDescriptions("[live]")
	return r
}

func (h *apiHandlers) mcpConfig(account string) (any, error) {
	cfg := h.configView()
	if cfg == nil {
		return nil, liveToolError("execution", "config", "runtime configuration is required")
	}
	info := map[string]any{
		"name": cfg.Name, "account": account, "markets": h.marketRefs(),
		"pairs": cfg.Pairs, "timeframes": cfg.RunTimeframes, "strategies": cfg.Strats(),
		"base_currency": cfg.BaseCurrency, "quote_currencies": cfg.QuoteCurrencies(), "max_open_orders": cfg.MaxOpenOrders,
		"max_simul_open": cfg.MaxSimulOpen, "display_timezone": cfg.DisplayTimezone,
	}
	if acc := cfg.Accounts[account]; acc != nil {
		info["no_trade"] = acc.NoTrade
	}
	return info, nil
}

type liveMCPLogArgs struct {
	End   int64 `json:"end,omitempty" jsonschema:"Exclusive byte offset from the previous page, or zero for the file tail"`
	Limit int64 `json:"limit,omitempty" jsonschema:"Maximum bytes, 1 to 16384"`
}

func (h *apiHandlers) mcpTailLog(_ context.Context, _ string, args liveMCPLogArgs, source *mcp.Source) (any, error) {
	if args.End < 0 || args.Limit < 0 || args.Limit > 16384 {
		return nil, liveToolError("validation", "pagination", "invalid log offset or byte limit")
	}
	buf, start, err := h.readLog(args.Limit, args.End)
	if err != nil {
		return nil, liveToolError("execution", "log", "robot log is unavailable")
	}
	if start > 0 {
		source.NextCursor = start
	}
	return map[string]any{"data": string(buf), "start": start}, nil
}

type liveMCPSeriesArgs struct {
	Source    string   `json:"source"`
	TimeFrame string   `json:"timeframe,omitempty"`
	Fields    []string `json:"fields,omitempty"`
	SID       int32    `json:"sid"`
	StartMS   int64    `json:"start_ms"`
	EndMS     int64    `json:"end_ms"`
	AfterMS   int64    `json:"after_ms,omitempty"`
	Limit     int      `json:"limit,omitempty"`
}

func (h *apiHandlers) mcpQuerySeries(ctx context.Context, _ string, args liveMCPSeriesArgs, source *mcp.Source) (any, error) {
	if args.SID <= 0 || strings.TrimSpace(args.Source) == "" || args.StartMS <= 0 || args.EndMS <= args.StartMS {
		return nil, liveToolError("validation", "range", "provide a source, a positive sid and a positive start before end")
	}
	if args.AfterMS != 0 && (args.AfterMS < args.StartMS || args.AfterMS >= args.EndMS) || args.Limit < 0 || args.Limit > 998 {
		return nil, liveToolError("validation", "pagination", "cursor outside the query window or limit outside 1 to 998")
	}
	for _, field := range args.Fields {
		if strings.TrimSpace(field) == "" || strings.Contains(field, ",") {
			return nil, liveToolError("validation", "fields", "use one nonempty name per field")
		}
	}
	limit := args.Limit
	if limit == 0 {
		limit = 100
	}
	source.StartMS, source.EndMS = &args.StartMS, &args.EndMS
	result, err := base.QuerySeries(ctx, h.deps.DataDeps(), base.SeriesArgs{
		Source: args.Source, TimeFrame: args.TimeFrame, SID: args.SID, Fields: strings.Join(args.Fields, ","),
		StartMS: max(args.StartMS, args.AfterMS), EndMS: args.EndMS, Limit: limit + 2,
	})
	if err != nil {
		return nil, liveToolError("query", "source", "could not read the requested series")
	}
	rows := result.Data
	for len(rows) > 0 && rows[0].TimeMS <= args.AfterMS {
		rows = rows[1:]
	}
	if len(rows) > limit {
		rows = rows[:limit]
		source.NextCursor = rows[limit-1].TimeMS
	}
	if rows == nil {
		rows = []*orm.DataSeries{}
	}
	result.Data = rows
	return result, nil
}

// liveServerLabel names the single-robot MCP server after its bound account.
func (h *apiHandlers) liveServerLabel() string {
	return h.deps.DefaultAccount
}
