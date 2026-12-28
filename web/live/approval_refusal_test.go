package live

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// A refused request names the configuration key and the requester's own offending value, and nothing about
// the rules of anyone else.
func TestPairedKeyRefusalsNameTheConfigKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*config.LiveMCPConfig)
		want []string
	}{
		{"approvals off", func(c *config.LiveMCPConfig) { c.Approvals.Enable = false }, []string{"api_server.mcp.approvals.enable is false"}},
		{"no node", func(c *config.LiveMCPConfig) { c.Approvals.Node = "" }, []string{"api_server.mcp.approvals.node is missing"}},
		{"bad node", func(c *config.LiveMCPConfig) { c.Approvals.Node = "a b" }, []string{"api_server.mcp.approvals.node", "a b"}},
		{"blocked", func(c *config.LiveMCPConfig) { c.Approvals.Blocked = true }, []string{"api_server.mcp.approvals.blocked is true"}},
		{"no rule", func(c *config.LiveMCPConfig) { c.Approvals.Rules[0].Principal = "trader" }, []string{"api_server.mcp.approvals.rules names agent:tk_", "agent:*"}},
		{"action", func(c *config.LiveMCPConfig) { c.Approvals.Rules[0].Actions = []string{"pause_entries"} }, []string{"rule for agent:*", "lacks close_order in actions"}},
		{"calls", func(c *config.LiveMCPConfig) { c.Approvals.Rules[0].MaxCalls = 900 }, []string{"max_calls 900", "1..600"}},
		{"pair", func(c *config.LiveMCPConfig) { c.Approvals.Rules[0].Pairs = []string{"ZZZ/USDT"} }, []string{"pair_not_allowed", "is not in pairs", "agent:*"}},
		{"strategy", func(c *config.LiveMCPConfig) { c.Approvals.Rules[0].Strategies = []string{"other"} }, []string{"strategy_not_allowed", "is not in strategies"}},
		{"order", func(c *config.LiveMCPConfig) {
			c.Approvals.Rules[0].MaxOrder = map[string]float64{"USDT": 0.001}
		}, []string{"order_limit", "exceeds max_order 0.001"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := pairedApprovalConfig()
			// A rule of another principal, whose contents must never reach this client.
			other := cfg.Approvals.Rules[0]
			other.Principal, other.Pairs, other.Strategies = "someone-else", []string{"SECRET/USDT"}, []string{"secret-strategy"}
			tc.edit(&cfg)
			cfg.Approvals.Rules = append(cfg.Approvals.Rules, other)
			app, _, _ := pairedApp(t, cfg)
			id, raw := keyClose(t, app, pairKey(t, app, "operate"), "refused", 1)
			if id != "" {
				t.Fatalf("accepted: %s", raw)
			}
			for _, want := range tc.want {
				if !strings.Contains(raw, want) {
					t.Errorf("want %q in %s", want, raw)
				}
			}
			for _, secret := range []string{"SECRET", "secret-strategy", "someone-else"} {
				if strings.Contains(raw, secret) {
					t.Errorf("another principal's rule leaked %q: %s", secret, raw)
				}
			}
		})
	}
}

func TestApprovalRequestLimitNamesTheKeyAndCount(t *testing.T) {
	cfg := pairedApprovalConfig()
	cfg.Approvals.Rules[0].MaxCalls = 1
	app, _, _ := pairedApp(t, cfg)
	key := pairKey(t, app, "operate")
	if id, raw := keyClose(t, app, key, "one", 1); id == "" {
		t.Fatal(raw)
	}
	if id, raw := keyClose(t, app, key, "two", 2); id != "" || !strings.Contains(raw, "max_calls is 1 and 1 is already used") ||
		!strings.Contains(raw, "rule for agent:*") {
		t.Fatalf("limit refusal: %s", raw)
	}
}

// An AI client cannot follow a relative link: it gets the configured dashboard address, or is told none is set.
func TestPairedKeyApprovalLink(t *testing.T) {
	for origin, want := range map[string]string{"": "/dash/approvals?id=", "https://bot.example.net": "https://bot.example.net/dash/approvals?id="} {
		cfg := pairedApprovalConfig()
		cfg.GatewayLink = &config.GatewayLinkConfig{DashboardURL: origin}
		app, _, _ := pairedApp(t, cfg)
		id, raw := keyClose(t, app, pairKey(t, app, "operate"), "link", 1)
		if id == "" || !strings.Contains(raw, want+id) {
			t.Fatalf("origin %q: %s", origin, raw)
		}
		if noted := strings.Contains(raw, "approval_url_note"); noted != (origin == "") ||
			noted && !strings.Contains(raw, "api_server.mcp.gateway_link.dashboard_url") {
			t.Fatalf("origin %q note: %s", origin, raw)
		}
	}
}
