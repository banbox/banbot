package dashboard

import (
	"context"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/advice"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

type versionOut struct {
	Version string `json:"version"`
}

// botInfoOps need no account: the version answers for the robot itself.
func (h *Dashboard) BotInfoOps() []op.Op {
	return []op.Op{
		op.Operation[*Dashboard, struct{}, versionOut]{
			Meta: op.Meta{Name: "get_bot_version", Summary: "Get the BanBot software version", Path: "/version", Level: op.Read, Idempotent: true},
			Handle: func(context.Context, *Dashboard, struct{}) (versionOut, error) {
				return versionOut{Version: core.Version}, nil
			},
		}.Bind(h),
	}
}

// riskSummaryOp reads risk and exposure of the principal's account; it is also the get_risk_summary tool,
// and the fleet gateway may forward it.
func (h *Dashboard) RiskSummaryOp() op.Op {
	return op.Operation[*Dashboard, struct{}, riskSummary]{
		Meta: op.Meta{Name: "get_risk_summary", Summary: "Read risk and exposure for the selected account", Path: "/risk_summary",
			Level: op.Read, Idempotent: true, Exposure: op.ExposeLocal | op.ExposeRemote | op.ExposeGateway},
		Handle: func(ctx context.Context, h *Dashboard, _ struct{}) (riskSummary, error) {
			p, err := op.RequireAccount(ctx)
			if err != nil {
				return riskSummary{}, err
			}
			if h.GatewayRead {
				return h.readRiskSummaryWithContext(ctx, p.Account), nil
			}
			return h.readRiskSummary(p.Account), nil
		},
	}.Bind(h)
}

// botAccountOps are the operations bound to the account of the request.
func (h *Dashboard) BotAccountOps() []op.Op {
	return slices.Concat([]op.Op{h.RiskSummaryOp(), base.PaletteOp(h, "/palette", h.searchPalette)}, h.ApprovalOps(), h.KillSwitchOps(), h.RiskFreezeOps())
}

// mountBotOps registers the operation routes of the /api/bot group (and the series reads under kline).
func (h *Dashboard) MountBotOps(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: h.RequestPrincipal}, h.BotInfoOps()...)
	op.Fiber(api, op.FiberOptions{Principal: h.AccountPrincipal}, h.BotAccountOps()...)
	h.MountDashboardOps(api)
	op.Fiber(api.Group("/kline"), op.FiberOptions{Principal: h.AccountPrincipal}, base.KlineSeriesOps(h.Deps.DataDeps())...)
}

// accountHeader is the header that binds a dashboard request to one of the robot's accounts.
var AccountHeader = op.Header{Name: "X-Account", Required: true,
	Description: "Account authorized for the JWT user and served by this robot."}

// dashboardOps are the account operations of the dashboard that are also MCP tools; their REST principal
// carries the highest level and the per-account roles (see requireAccountRole).
func (h *Dashboard) DashboardOps() []op.Op {
	return slices.Concat(h.AccountReadOps(), h.OrderReadOps(), h.statusOps(), h.AccountWriteOps(), h.Advice.ReadOps())
}

// mountDashboardOps registers the dashboard operation routes on router.
func (h *Dashboard) MountDashboardOps(router fiber.Router) {
	router.Use(advice.PushPath, advice.LimitBody)
	op.Fiber(router, op.FiberOptions{Principal: h.DashboardPrincipal, Before: []fiber.Handler{common.MarketFromRequest}},
		slices.Concat(h.DashboardOps(), h.ToolOps(), h.DashboardOnlyOps(), h.ControlOps(), h.ConfigEditOps(), []op.Op{h.NotificationTestOp()}, h.Advice.PushOps())...)
}
