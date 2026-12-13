package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
)

// A pure time-series dry-run account has no factor cost model, so its paper
// fee must come from the exchange fee configuration instead of being zero.
func TestConfiguredTakerFeeForTimeSeriesDryRun(t *testing.T) {
	fees := func(v any) *config.Config {
		return &config.Config{Markets: config.SingleMarket("crypto", "binance", "linear"), Venues: map[string]map[string]any{"binance": {"fees": v}}}
	}
	for name, tc := range map[string]struct {
		cfg  *config.Config
		want float64
		bad  bool
	}{
		"configured":        {fees(map[string]any{"linear": map[string]any{"taker": 0.0005, "maker": 0.0002}}), 0.0005, false},
		"other market only": {fees(map[string]any{"spot": map[string]any{"taker": 0.001}}), 0, false},
		"no fees section":   {&config.Config{Markets: config.SingleMarket("crypto", "binance", "linear")}, 0, false},
		"no market":         {&config.Config{}, 0, false},
		"market options":    {&config.Config{Markets: map[string]*config.MarketConfig{"crypto": {Venue: "binance", Type: "linear", Options: map[string]any{"fees": map[string]any{"linear": map[string]any{"taker": 0.0007}}}}}, Venues: map[string]map[string]any{"binance": {"fees": map[string]any{"linear": map[string]any{"taker": 0.0005}}}}}, 0.0007, false},
		// the fee is read for the account's own venue session, whatever other markets the runtime has
		"several markets": {&config.Config{Markets: map[string]*config.MarketConfig{"crypto": {Venue: "binance", Type: "linear"}, "spot": {Venue: "binance", Type: "spot"}, "other": {Venue: "okx", Type: "linear"}},
			Venues: map[string]map[string]any{"binance": {"fees": map[string]any{"linear": map[string]any{"taker": 0.0004}, "spot": map[string]any{"taker": 0.001}}}, "okx": {"fees": map[string]any{"linear": map[string]any{"taker": 0.0009}}}}}, 0.0004, false},
		"negative":   {fees(map[string]any{"linear": map[string]any{"taker": -0.1}}), 0, true},
		"not a rate": {fees(map[string]any{"linear": map[string]any{"taker": 1.5}}), 0, true},
		"malformed":  {fees("0.0005"), 0, true},
	} {
		got, err := configuredTakerFee(tc.cfg, "binance", "linear")
		if (err != nil) != tc.bad || got != tc.want {
			t.Fatalf("%s: fee=%v err=%v", name, got, err)
		}
	}
	if !pureTimeSeriesAccount([]runner.Config{{
		AccountConfig: runner.AccountConfig{
			AccountID: "a",
		},
	}}) {
		t.Fatal("an account without factor strategies is a time-series account")
	}
	if pureTimeSeriesAccount([]runner.Config{{
		AccountConfig: runner.AccountConfig{
			AccountID: "a",
		},
	}, {
		AccountConfig: runner.AccountConfig{
			AccountID:  "a",
			StrategyID: "factor",
		},
	}}) {
		t.Fatal("a factor strategy brings its own cost model")
	}
	if pureTimeSeriesAccount(nil) {
		t.Fatal("no configuration is not a time-series account")
	}
}
