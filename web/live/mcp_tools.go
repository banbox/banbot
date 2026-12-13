package live

import (
	"embed"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/op"
)

// promptFiles holds the MCP prompt texts (prompts/<name>.md).
//
//go:embed prompts/*.md
var promptFiles embed.FS

func liveToolError(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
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
	mcp.RegisterPromptFile(r, promptFiles, "readonly_inspection", "Inspect the selected live account using read-only tools", mcp.Read)
	h.registerMCPWrites(r)
	h.registerMCPScripts(r)
	h.registerMCPCoverage(r)
	// The robot's own tool declarations carry the gateway exposure; they must match the gateway contract.
	if problems := checkGatewayContract(r, gateway.NewContract()); len(problems) > 0 {
		panic("gateway contract mismatch: " + strings.Join(problems, "; "))
	}
	r.LabelDescriptions("[live]")
	return r
}

// liveServerLabel names the single-robot MCP server after its bound account.
func (h *apiHandlers) liveServerLabel() string {
	return h.deps.DefaultAccount
}
