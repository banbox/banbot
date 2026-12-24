package dev

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/web/mcp"
)

// A rejected configuration tells the client what is wrong with it, without the server's file paths.
func TestSubmitBacktestReportsConfigurationErrors(t *testing.T) {
	s, r, root := confirmFixture(t)
	for name, tc := range map[string]struct{ yaml, want string }{
		"no policy": {"time_start: '20240101'\ntime_end: '20240201'\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\n", "run_policy is required"},
		"bad yaml":  {"time_start: [\n", "yaml"},
		"bad type":  {"run_policy: 5\n", "run_policy"},
	} {
		result := callMCP(t, r, mcp.Run, "submit_backtest", map[string]any{"configs": map[string]any{"c.yml": tc.yaml}, "idempotency_key": name})
		e := result.Error
		if e == nil || e.Code != mcp.CodeInvalidArgument || !strings.Contains(e.Reason, tc.want) || !strings.Contains(e.Next, "backtest_preflight") {
			t.Errorf("%s: %+v", name, e)
			continue
		}
		for _, secret := range []string{root, s.DataDir(), "banbot-web-config-", " at /"} {
			if strings.Contains(e.Reason, secret) {
				t.Errorf("%s: reason leaks %q: %s", name, secret, e.Reason)
			}
		}
	}
}
