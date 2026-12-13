package data

import (
	"testing"

	"github.com/banbox/banbot/series"
)

func TestSubscriptionLegacyStreamKeyCompatibility(t *testing.T) {
	key := series.DataSubKey("", 7, "1h")
	if key != "kline:7:1h" {
		t.Fatal(key)
	}
	source, sid, tf, ok := series.ParseDataSubKey(key)
	if !ok || source != "kline" || sid != 7 || tf != "1h" {
		t.Fatalf("key roundtrip: %s %d %s %v", source, sid, tf, ok)
	}
}
