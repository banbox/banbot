package gwlink

import (
	"embed"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
)

// promptFiles holds the MCP prompt texts (prompts/<name>.md).
//
//go:embed prompts/*.md
var promptFiles embed.FS

func (h *Link) LiveMCPRegistry(market *common.DashboardMarket) *mcp.Registry {
	location, _ := h.DisplayLocation("")
	r := mcp.NewRegistry(core.Version, location.String())
	r.SetServerName(mcp.LiveServerName(h.liveServerLabel()))
	op.MCP(r, common.WithMarket(market, h.DashboardOps()...)...)
	op.MCP(r, op.WithAccount(h.RiskSummaryOp())...)
	op.MCP(r, op.WithAccount(h.ApprovalRulesOp())...)
	h.RegisterMCPInspection(r)
	op.MCP(r, op.WithAccount(h.ToolOps()...)...)
	mcp.RegisterPromptFile(r, promptFiles, "readonly_inspection", "Inspect the selected live account using read-only tools", mcp.Read)
	h.registerMCPWrites(r)
	h.RegisterMCPScripts(r)
	h.registerMCPCoverage(r)
	// The robot's own tool declarations carry the gateway exposure; they must match the gateway contract.
	if problems := checkGatewayContract(r, gateway.NewContract()); len(problems) > 0 {
		panic("gateway contract mismatch: " + strings.Join(problems, "; "))
	}
	r.LabelDescriptions("[live]")
	return r
}

// liveServerLabel names the single-robot MCP server after its bound account.
func (h *Link) liveServerLabel() string {
	return h.Deps.DefaultAccount
}
