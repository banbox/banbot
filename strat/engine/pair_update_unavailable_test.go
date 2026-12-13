package engine

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

func TestUpdatePairsMissingHooksExplainsUnavailable(t *testing.T) {
	stg := &strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			Name: "test",
		},
	}
	_, err := UpdatePairs(stg, PairUpdateReq{Add: []string{"BTC/USDT"}})
	if err == nil {
		t.Fatal("expected error when hooks are not set")
	}
	if err.Code != core.ErrRunTime {
		t.Fatalf("error code = %d, want %d", err.Code, core.ErrRunTime)
	}
	if !strings.Contains(err.Short(), "not available") {
		t.Fatalf("message should explain unavailability: %q", err.Short())
	}
}
