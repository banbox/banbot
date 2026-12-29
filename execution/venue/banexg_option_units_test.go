package venue

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
)

// binanceOptionInfo is the eapi exchangeInfo of one BTC contract (1 BTC each) and one DOGE contract (1000 DOGE).
const binanceOptionInfo = `{"optionSymbols":[
{"symbol":"BTC-261225-100000-C","side":"CALL","strikePrice":"100000","underlying":"BTCUSDT","unit":1,"quoteAsset":"USDT","status":"TRADING","expiryDate":1798185600000,
 "priceScale":2,"quantityScale":2,"filters":[{"filterType":"PRICE_FILTER","tickSize":"5","minPrice":"5","maxPrice":"100000"},{"filterType":"LOT_SIZE","minQty":"0.01","maxQty":"100","stepSize":"0.01"}]},
{"symbol":"DOGE-261225-0.5-C","side":"CALL","strikePrice":"0.5","underlying":"DOGEUSDT","unit":1000,"quoteAsset":"USDT","status":"TRADING","expiryDate":1798185600000,
 "priceScale":5,"quantityScale":0,"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.00001","minPrice":"0.00001","maxPrice":"10"},{"filterType":"LOT_SIZE","minQty":"1","maxQty":"10000","stepSize":"1"}]}]}`

// banexg states crypto option amounts in base units, so the ledger books quantity x premium and must not apply
// the venue contract size again. A banexg release that changes the unit makes this test fail.
func TestBanexgOptionQuantityUnits(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(binanceOptionInfo))
	}))
	defer server.Close()
	exchange, err := bex.New("binance", map[string]interface{}{banexg.OptMarketType: banexg.MarketOption, banexg.OptCareMarkets: []string{banexg.MarketOption},
		banexg.OptHosts: map[string]string{"eapiPublic": server.URL}})
	if err != nil {
		t.Fatal(err)
	}
	markets, loadErr := exchange.LoadMarkets(true, nil)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	currency := &banexg.Currency{Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}
	found := 0
	for _, market := range markets {
		if !market.Option {
			continue
		}
		found++
		step := 0.01
		if market.Base == "DOGE" {
			step = 1000
		}
		if market.Precision.Amount != step {
			t.Fatalf("%s: banexg option amounts changed unit (amount step %v, base units would be %v)", market.Symbol, market.Precision.Amount, step)
		}
		got, err := InstrumentFromBanexgMarket(market.Symbol, market, currency, optionRules(market))
		if err != nil {
			t.Fatal(market.Symbol, err)
		}
		// 50 steps of the base-unit amount at a premium of 2000 per base unit
		if notional := got.Notional(50, dnum.NewFromInt(2000)); !notional.Equal(dnum.NewFromInt(int64(50 * 2000 * step))) {
			t.Fatal(market.Symbol, "option notional", notional)
		}
	}
	if found != 2 {
		t.Fatal("option fixtures not parsed", found, len(markets))
	}
}

func optionRules(market *banexg.Market) BanexgRules {
	return BanexgRules{Venue: "binance", UnderlyingID: market.Base + "/USDT", Resolve: func(spec *rule.Spec) (*rule.RuleSet, error) {
		resolver, err := profile.NewResolver()
		if err != nil {
			return nil, err
		}
		return resolver.Resolve("crypto", spec)
	}}
}
