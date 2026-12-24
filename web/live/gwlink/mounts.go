package gwlink

import (
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/op"
)

// apiMounts lists every operation route of this robot with its prefix; the OpenAPI document and the
// generated TypeScript types are built from it.
func (h *Link) ApiMounts(cfg config.LiveMCPConfig) []op.Mount {
	connectOps := h.ConnectOps(cfg)
	return []op.Mount{
		{Prefix: "/api", Ops: slices.Concat(connectOps[:1], h.PublicOps(), []op.Op{h.InspectResultOp()})},
		{Prefix: "/api/bot", Ops: h.BotInfoOps()},
		{Prefix: "/api/bot", Ops: slices.Concat(h.BotAccountOps(), h.DashboardOps(), h.ToolOps(), h.DashboardOnlyOps(), h.ControlOps(), h.ConfigEditOps(), []op.Op{h.NotificationTestOp(), h.MCPCallsOp()}, h.ScriptReadOps(), h.ScriptPreAuthOps(), []op.Op{h.AgentOrderOp()}, h.Advice.PushOps()), Headers: []op.Header{dashboard.AccountHeader}},
		{Prefix: "/api/bot", Ops: connectOps[1:], Headers: []op.Header{{Name: "X-Account", Description: dashboard.AccountHeader.Description}}},
		{Prefix: "/api/bot/kline", Ops: base.KlineSeriesOps(h.Deps.DataDeps()), Headers: []op.Header{dashboard.AccountHeader}},
		{Prefix: "/api/kline", Ops: base.KlineOps(h.Deps.DataDeps())},
	}
}

// openAPIDoc is the OpenAPI 3.1 document of the robot's operation routes, built once per server.
func (h *Link) openAPIDoc(cfg config.LiveMCPConfig) []byte {
	return op.Marshal(op.OpenAPI(op.DocInfo{Title: "BanBot Live API", Version: "2.0.0",
		Schemes: map[string]map[string]string{"botJWT": op.BearerJWT()}}, h.ApiMounts(cfg)...))
}
