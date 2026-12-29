package config

import "testing"

func TestMarketMayHold(t *testing.T) {
	spotUSDT := &MarketConfig{Type: "spot", Quote: []string{"USDT"}, Profile: "crypto"}
	perp := &MarketConfig{Type: "linear", Kind: []string{"perp"}, Profile: "crypto"}
	stock := &MarketConfig{Asset: []string{"stock", "etf"}, Profile: "us_stock"}
	bare := &MarketConfig{Profile: "crypto"}
	cases := []struct {
		market *MarketConfig
		symbol string
		want   bool
	}{
		{spotUSDT, "BTC/USDT", true},
		{spotUSDT, "BTC/USDC", false},
		{spotUSDT, "BTC/USDT:USDT", false},
		{spotUSDT, "AAPL.US", false},
		{spotUSDT, "BTC", true},
		{perp, "BTC/USDT:USDT", true},
		{perp, "BTC", true}, // a short name says nothing about the market type
		{perp, "BTC/USDT", false},
		{perp, "BTC/USDT:USDT-241227", false},
		{perp, "600519.SH", false},
		{stock, "AAPL.US", true},
		{stock, "600519.SH", true},
		{stock, "BTC/USDT", false},
		{stock, "AAPL", true},
		{bare, "AAPL.US", false},
		{bare, "BTC/USDT", true},
	}
	for _, tc := range cases {
		if got := tc.market.MayHold("m", tc.symbol); got != tc.want {
			t.Errorf("%+v holds %q = %v, want %v", tc.market, tc.symbol, got, tc.want)
		}
	}
}

func TestMarketDeclaredSettlement(t *testing.T) {
	cases := []struct {
		market *MarketConfig
		want   string
	}{
		{&MarketConfig{Quote: []string{"USDT"}}, "USDT"},
		{&MarketConfig{Quote: []string{"USDT", "USDC"}}, ""},
		{&MarketConfig{Quote: []string{"USD"}, Settle: []string{"BTC"}, Type: "inverse"}, "BTC"},
		{&MarketConfig{Quote: []string{"USD"}, Type: "inverse"}, ""},
		{&MarketConfig{}, ""},
	}
	for _, tc := range cases {
		if got := tc.market.DeclaredSettlement(); got != tc.want {
			t.Errorf("%+v settles in %q, want %q", tc.market, got, tc.want)
		}
	}
}

func TestAccountCapital(t *testing.T) {
	c := &Config{WalletAmounts: map[string]float64{"USDT": 100, "USD": 7}, Accounts: map[string]*AccountConfig{"a": {WalletAmounts: map[string]float64{"USDT": 40}}, "b": {}}}
	for _, tc := range []struct {
		account, currency string
		amount            float64
		own               bool
	}{{"a", "USDT", 40, true}, {"a", "USD", 7, false}, {"b", "USDT", 100, false}, {"zz", "USDT", 100, false}, {"b", "BTC", 0, false}} {
		if amount, own := c.AccountCapital(tc.account, tc.currency); amount != tc.amount || own != tc.own {
			t.Errorf("%s %s = %v %v, want %v %v", tc.account, tc.currency, amount, own, tc.amount, tc.own)
		}
	}
}
