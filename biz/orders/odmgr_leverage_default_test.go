package orders

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/rtenv"
)

func TestAccountLeverageOmittedDefaultsToOne(t *testing.T) {
	mgr := &SimBroker{}
	if got := mgr.accountLeverage(); got != 1 {
		t.Fatalf("omitted leverage = %v, want 1 to avoid infinite margin", got)
	}
	mgr.RuntimeCfg.accountLeverage = 3
	if got := mgr.accountLeverage(); got != 3 {
		t.Fatalf("explicit leverage changed: %v", got)
	}
}

// The account leverage an order manager defaults to is 1 on a spot session, whatever `leverage` says.
func TestRuntimeOrderConfigSpotSessionHasNoLeverage(t *testing.T) {
	cfg := &config.Config{Leverage: 3, BaseCurrency: "USDT",
		Markets:  map[string]*config.MarketConfig{"spot": {Venue: "binance", Type: "spot"}, "perp": {Venue: "binance", Type: "linear"}},
		Accounts: map[string]*config.AccountConfig{"cash": {Venue: "binance", MarketType: "spot"}, "fut": {Venue: "binance", MarketType: "linear"}}}
	deps := &biz.RuntimeDeps{Env: &rtenv.Env{Config: config.NewSpecWithDirs(cfg, t.TempDir(), "")}}
	if got := MakeRuntimeOrderConfig(deps, "cash").accountLeverage; got != 1 {
		t.Fatalf("spot account leverage = %v, want 1", got)
	}
	if got := MakeRuntimeOrderConfig(deps, "fut").accountLeverage; got != 3 {
		t.Fatalf("contract account leverage = %v, want 3", got)
	}
}
