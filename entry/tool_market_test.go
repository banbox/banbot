package entry

import (
	"strings"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func toolVenue(id, marketType string) banexg.BanExchange {
	return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
}

func TestRuntimeToolQueriesNeedsAMarketLabelWithSeveralMarkets(t *testing.T) {
	rt := &runtime.Runtime{Env: &rtenv.Env{Markets: exgmarket.MarketsOf(toolVenue("alpha", banexg.MarketSpot), toolVenue("beta", banexg.MarketLinear))}}
	_, _, err := runtimeToolQueries(rt, nil, "kline maintenance", "")
	if err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("several markets without a label = %v, want a not-supported error", err)
	}
	for _, part := range []string{"kline maintenance", "alpha_spot, beta_linear", "--market <label>"} {
		if !strings.Contains(err.Short(), part) {
			t.Fatalf("error %q does not contain %q", err.Short(), part)
		}
	}
	_, _, err = runtimeToolQueries(rt, nil, "kline maintenance", "gamma_spot")
	if err == nil || err.Code != errs.CodeParamInvalid || !strings.Contains(err.Short(), "alpha_spot, beta_linear") {
		t.Fatalf("unknown label = %v, want a param error naming the labels", err)
	}
}

func TestMarketFlagIsBoundOnMarketTools(t *testing.T) {
	for _, path := range [][]string{{"kline", "load"}, {"kline", "agg"}, {"kline", "export"}, {"kline", "purge"}, {"kline", "adj-calc"}, {"kline", "adj-export"}, {"kline", "correct"}, {"kline", "repair-ranges"}, {"kline", "verify"}, {"tool", "corr"}, {"tool", "test-live-bars"}} {
		cmd, _, err := NewRootCommand().Find(path)
		if err != nil || cmd.Flags().Lookup("market") == nil {
			t.Fatalf("%v: no --market flag (%v)", path, err)
		}
	}
}
