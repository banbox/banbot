// Package testutil provides shared test-only helpers.
package testutil

import (
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/testguard"
)

// RequireIntegration skips tests that need a real database or another service of this machine. Tests that leave the
// machine use RequireLive.
func RequireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("BANBOT_TEST_INTEGRATION") != "1" {
		t.Skip("set BANBOT_TEST_INTEGRATION=1 to run external integration test")
	}
}

// ExchangeHosts are the public hosts of the Binance market data the live tests read.
var ExchangeHosts = []string{"binance.com", "binance.vision"}

// RequireLive skips a test that needs the real exchange or another remote host unless, besides RequireIntegration,
// testguard lets hosts through; without it the guard would end the whole test binary at the first lookup.
func RequireLive(t *testing.T, hosts ...string) {
	t.Helper()
	RequireIntegration(t)
	if !testguard.LiveAllowed(hosts...) {
		t.Skipf("needs the real network: set BAN_TEST_LIVE=1 or BAN_TEST_ALLOW_HOSTS=%s", strings.Join(hosts, ","))
	}
}
