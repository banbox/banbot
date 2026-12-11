package core

import "testing"

func TestFormatPairGroupsPrintsPairsAsGivenInKeyOrder(t *testing.T) {
	items := map[string][]string{
		"b": {"ETH/USDT:USDT", "AAPL"},
		"a": {"BTC/USDT"},
	}
	got := FormatPairGroups(items, true)
	want := "【a】\n(1): BTC/USDT\n【b】\n(2): AAPL ETH/USDT:USDT\n"
	if got != want {
		t.Fatalf("FormatPairGroups = %q, want %q", got, want)
	}
	if FormatPairGroups(nil, false) != "" {
		t.Fatal("no groups must format to nothing")
	}
}
