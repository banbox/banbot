package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
)

func TestSnapshotForOrderIdentityDoesNotMutatePrimarySnapshot(t *testing.T) {
	cfg := &config.Config{Markets: config.SingleMarket("crypto", "binance", "spot"), BaseCurrency: "USDT"}
	if err := cfg.NormalizeMarkets(); err != nil {
		t.Fatal(err)
	}
	primary := config.NewSpecWithDirs(cfg, t.TempDir(), "")
	child, err := snapshotForOrderIdentity(primary, "binance", "linear")
	if err != nil {
		t.Fatal(err)
	}
	if len(primary.View().Markets) != 1 || primary.View().Markets["crypto"].Venue != "binance" || primary.View().Markets["crypto"].Type != "spot" {
		t.Fatalf("primary snapshot was mutated: %#v", primary.View().Markets)
	}
	labels := child.View().MarketLabels()
	if len(labels) != 1 {
		t.Fatalf("child snapshot markets = %v", labels)
	}
	label, market := labels[0], child.View().Markets[labels[0]]
	if label != "binance_linear" || market.TradeVenue() != "binance" || market.Type != "linear" || market.Profile != "crypto" {
		t.Fatalf("child snapshot identity = %s %#v", label, market)
	}
	if child.DataDir() != primary.DataDir() {
		t.Fatalf("child data dir = %q", child.DataDir())
	}
}
