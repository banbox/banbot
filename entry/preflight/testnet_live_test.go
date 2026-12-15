package preflight

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
)

// TestBinanceFuturesTestnetCheckAccount is the opt-in integration test of `env: test` against the real Binance USD-M
// futures demo/testnet (demo-fapi.binance.com). It is skipped unless BANBOT_TESTNET_BINANCE_KEY and
// BANBOT_TESTNET_BINANCE_SECRET hold the keys of a Binance futures testnet account (never production keys: the test
// refuses to run without the test environment resolving to test hosts).
//
// It reads the account through the same CheckAccounts a live start and `tool check-account` use. With
// BANBOT_TESTNET_ORDER=1 it also places and cancels one far-from-market limit buy on BTC/USDT:USDT (about 50% below
// the last price, quantity at the venue minimum) so the order path is exercised without a fill.
func TestBinanceFuturesTestnetCheckAccount(t *testing.T) {
	key, secret := os.Getenv("BANBOT_TESTNET_BINANCE_KEY"), os.Getenv("BANBOT_TESTNET_BINANCE_SECRET")
	if key == "" || secret == "" {
		t.Skip("set BANBOT_TESTNET_BINANCE_KEY and BANBOT_TESTNET_BINANCE_SECRET to run against the Binance futures testnet")
	}
	text := `base_currency: USDT
env: test
markets:
  crypto: {venue: binance, type: linear}
accounts:
  testnet:
    venue: binance
    test: {api_key: ` + key + `, api_secret: ` + secret + `}
run_policy:
  - {name: X, run_timeframes: [1h]}
`
	cfg, secrets := loadReportConfigText(t, text)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	report, err := CheckAccounts(ctx, cfg, secrets, AccountsOptions{Env: "test", MarketTypes: []string{banexg.MarketLinear}})
	if err != nil {
		t.Fatal(err)
	}
	if report.Env != "test" || len(report.Results) != 1 || report.Results[0].Status != AccountPassed {
		t.Fatalf("testnet account check: %+v", report)
	}
	if os.Getenv("BANBOT_TESTNET_ORDER") != "1" {
		return
	}
	testnetOrderRoundTrip(t, ctx, key, secret)
}

func testnetOrderRoundTrip(t *testing.T, ctx context.Context, key, secret string) {
	t.Helper()
	venue, nerr := newTestnetVenue(key, secret)
	if nerr != nil {
		t.Fatal(nerr)
	}
	defer venue.Close()
	exg, ok := venue.(interface {
		banexg.Venue
		banexg.OrderTrader
		banexg.TickerFetcher
	})
	if !ok {
		t.Fatal("binance lacks the order or ticker capability")
	}
	const symbol = "BTC/USDT:USDT"
	params := map[string]interface{}{banexg.ParamContext: ctx}
	if _, err := exg.LoadMarkets(false, params); err != nil {
		t.Fatal(err.Short())
	}
	tickers, terr := exg.FetchTickers([]string{symbol}, params)
	if terr != nil || len(tickers) != 1 || tickers[0].Last <= 0 {
		t.Fatalf("ticker: %v %v", tickers, terr)
	}
	price := tickers[0].Last * 0.5
	order, oerr := exg.CreateOrder(symbol, banexg.OdTypeLimit, banexg.OdSideBuy, 0.002, price, params)
	if oerr != nil {
		t.Fatalf("testnet limit order: %v", oerr.Short())
	}
	if _, cerr := exg.CancelOrder(order.ID, symbol, params); cerr != nil {
		t.Fatalf("cancel %s: %v (cancel it by hand on the testnet)", order.ID, cerr.Short())
	}
}

// newTestnetVenue opens a Binance USD-M session on the test environment with the given testnet keys.
func newTestnetVenue(key, secret string) (banexg.Venue, *errs.Error) {
	return bex.New("binance", map[string]interface{}{banexg.OptEnv: "test", banexg.OptMarketType: banexg.MarketLinear,
		banexg.OptApiKey: key, banexg.OptApiSecret: secret})
}
