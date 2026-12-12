package live

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
)

// The robot decides what the gateway may forward from the Exposure of its own registry; the
// gateway's lists only seed it, so a tool the robot does not register can never be forwarded.
func TestGatewayExposureComesFromTheRegistry(t *testing.T) {
	_, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	registry := h.liveMCPRegistry(nil)
	reads := registry.Exposed(mcp.ExposeGateway)
	contract := gateway.NewContract()
	want := slices.Sorted(slices.Values(contract.AccountReads()))
	if got := slices.Sorted(slices.Values(reads)); !slices.Equal(got, want) {
		t.Fatalf("gateway reads = %v, want %v", got, want)
	}
	for _, name := range reads {
		if !contract.IsAccountRead(name) || !registry.IsExposed(name, mcp.ExposeGateway) {
			t.Errorf("%s: gateway and registry disagree on the account read", name)
		}
	}
	for _, name := range registry.Exposed(mcp.ExposeGatewayWrite) {
		if !contract.IsWriteAction(name) {
			t.Errorf("%s is forwarded as a write but the gateway does not know it", name)
		}
	}
	if registry.IsExposed("get_kline", mcp.ExposeGateway) || registry.IsExposed("get_config", mcp.ExposeGateway) {
		t.Fatal("tools outside the gateway lists must stay local")
	}
	// get_risk_summary is an operation: it declares the gateway exposure itself
	if !registry.IsExposed("get_risk_summary", mcp.ExposeGateway) {
		t.Fatal("the risk summary operation must carry the gateway exposure")
	}
}

// Every tool the gateway forwards must exist on the robot with a compatible level: account reads are
// read-level, approval requests need at least operate, and the approval reads of one's own requests are
// read-level.
func TestGatewayContractToolsAreRegisteredAtTheRightLevel(t *testing.T) {
	_, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	registry := h.liveMCPRegistry(nil)
	contract := gateway.NewContract()
	for _, name := range contract.AccountReads() {
		tool, ok := registry.Lookup(name)
		if !ok {
			t.Errorf("gateway read %s is not registered on the robot", name)
		} else if tool.Level != mcp.Read {
			t.Errorf("gateway read %s has level %d, want read", name, tool.Level)
		}
	}
	for _, name := range contract.WriteActions() {
		tool, ok := registry.Lookup(name)
		if !ok {
			continue // writes depend on the robot's configuration (approvals, script pre-authorization)
		}
		if contract.IsApprovalRead(name) != (tool.Level == mcp.Read) {
			t.Errorf("gateway write %s has level %d, approval read = %v", name, tool.Level, contract.IsApprovalRead(name))
		}
	}
}
