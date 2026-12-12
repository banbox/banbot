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
	want := slices.Sorted(slices.Values(gateway.AccountReads()))
	if got := slices.Sorted(slices.Values(reads)); !slices.Equal(got, want) {
		t.Fatalf("gateway reads = %v, want %v", got, want)
	}
	for _, name := range reads {
		if !gateway.IsAccountRead(name) || !registry.IsExposed(name, mcp.ExposeGateway) {
			t.Errorf("%s: gateway and registry disagree on the account read", name)
		}
	}
	for _, name := range registry.Exposed(mcp.ExposeGatewayWrite) {
		if !gateway.IsWriteAction(name) {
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
