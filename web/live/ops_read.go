package live

import (
	"context"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

type versionOut struct {
	Version string `json:"version"`
}

// botInfoOps need no account: the version answers for the robot itself.
func (h *apiHandlers) botInfoOps() []op.Op {
	return []op.Op{
		op.Operation[*apiHandlers, struct{}, versionOut]{
			Meta: op.Meta{Name: "get_bot_version", Summary: "Get the BanBot software version", Path: "/version", Level: op.Read, Idempotent: true},
			Handle: func(context.Context, *apiHandlers, struct{}) (versionOut, error) {
				return versionOut{Version: core.Version}, nil
			},
		}.Bind(h),
	}
}

// riskSummaryOp reads risk and exposure of the principal's account; it is also the get_risk_summary tool,
// and the fleet gateway may forward it.
func (h *apiHandlers) riskSummaryOp() op.Op {
	return op.Operation[*apiHandlers, struct{}, riskSummary]{
		Meta: op.Meta{Name: "get_risk_summary", Summary: "Read risk and exposure for the selected account", Path: "/risk_summary",
			Level: op.Read, Idempotent: true, Exposure: op.ExposeLocal | op.ExposeRemote | op.ExposeGateway},
		Handle: func(ctx context.Context, h *apiHandlers, _ struct{}) (riskSummary, error) {
			p, err := op.RequireAccount(ctx)
			if err != nil {
				return riskSummary{}, err
			}
			if h.gatewayRead {
				return h.readRiskSummaryWithContext(ctx, p.Account), nil
			}
			return h.readRiskSummary(p.Account), nil
		},
	}.Bind(h)
}

// botAccountOps are the operations bound to the account of the request.
func (h *apiHandlers) botAccountOps() []op.Op {
	return slices.Concat([]op.Op{h.riskSummaryOp(), base.PaletteOp(h, "/palette", h.searchPalette)}, h.approvalOps(), h.killSwitchOps())
}

// mountBotOps registers the operation routes of the /api/bot group (and the series reads under kline).
func (h *apiHandlers) mountBotOps(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: h.requestPrincipal}, h.botInfoOps()...)
	op.Fiber(api, op.FiberOptions{Principal: h.accountPrincipal}, h.botAccountOps()...)
	h.mountDashboardOps(api)
	op.Fiber(api.Group("/kline"), op.FiberOptions{Principal: h.accountPrincipal}, base.KlineSeriesOps(h.deps.DataDeps())...)
}

// accountHeader is the header that binds a dashboard request to one of the robot's accounts.
var accountHeader = op.Header{Name: "X-Account", Required: true,
	Description: "Account authorized for the JWT user and served by this robot."}

// apiMounts lists every operation route of this robot with its prefix; the OpenAPI document and the
// generated TypeScript types are built from it.
func (h *apiHandlers) apiMounts(cfg config.LiveMCPConfig) []op.Mount {
	connectOps := h.connectOps(cfg)
	return []op.Mount{
		{Prefix: "/api", Ops: slices.Concat(connectOps[:1], h.publicOps(), []op.Op{h.inspectResultOp()})},
		{Prefix: "/api/bot", Ops: h.botInfoOps()},
		{Prefix: "/api/bot", Ops: slices.Concat(h.botAccountOps(), h.dashboardOps(), h.toolOps(), h.dashboardOnlyOps(), h.controlOps(), h.configEditOps(), []op.Op{h.notificationTestOp()}, h.scriptReadOps(), h.scriptPreAuthOps(), []op.Op{h.agentOrderOp()}), Headers: []op.Header{accountHeader}},
		{Prefix: "/api/bot", Ops: connectOps[1:], Headers: []op.Header{{Name: "X-Account", Description: accountHeader.Description}}},
		{Prefix: "/api/bot/kline", Ops: base.KlineSeriesOps(h.deps.DataDeps()), Headers: []op.Header{accountHeader}},
		{Prefix: "/api/kline", Ops: base.KlineOps(h.deps.DataDeps())},
	}
}

// openAPIDoc is the OpenAPI 3.1 document of the robot's operation routes, built once per server.
func (h *apiHandlers) openAPIDoc(cfg config.LiveMCPConfig) []byte {
	return op.Marshal(op.OpenAPI(op.DocInfo{Title: "BanBot Live API", Version: "2.0.0",
		Schemes: map[string]map[string]string{"botJWT": op.BearerJWT()}}, h.apiMounts(cfg)...))
}

// OpMounts lists the operation routes a live robot can serve, for the generated TypeScript types.
func OpMounts() []op.Mount {
	return newAPIHandlers(nil).apiMounts(config.LiveMCPConfig{})
}

// dashboardOps are the account operations of the dashboard that are also MCP tools; their REST principal
// carries the highest level and the per-account roles (see requireAccountRole).
func (h *apiHandlers) dashboardOps() []op.Op {
	return slices.Concat(h.accountReadOps(), h.orderReadOps(), h.statusOps(), h.accountWriteOps())
}

// mountDashboardOps registers the dashboard operation routes on router.
func (h *apiHandlers) mountDashboardOps(router fiber.Router) {
	op.Fiber(router, op.FiberOptions{Principal: h.dashboardPrincipal, Before: []fiber.Handler{marketFromRequest}},
		slices.Concat(h.dashboardOps(), h.toolOps(), h.dashboardOnlyOps(), h.controlOps(), h.configEditOps(), []op.Op{h.notificationTestOp()})...)
}
