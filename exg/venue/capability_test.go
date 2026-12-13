package venue

import (
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func assertVenueNotSupported(t *testing.T, err *errs.Error, what, venue string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: got no error, want not supported by venue %s", what, venue)
	}
	if err.Code != errs.CodeNotSupport || !IsNotSupported(err) {
		t.Fatalf("%s: error code = %d (%s), want CodeNotSupport", what, err.Code, err.Short())
	}
	want := what + " is not supported by venue " + venue
	if !strings.Contains(err.Short(), want) {
		t.Fatalf("error %q does not contain %q", err.Short(), want)
	}
}

func TestDataOnlyVenueDegradesHonestly(t *testing.T) {
	stub := &feedVenueStub{bareVenueStub: bareVenueStub{id: "feedonly"}}
	// the bare adapter and a transparent wrapper around it must answer the same
	for name, exchange := range map[string]banexg.Venue{
		"adapter": stub,
		"wrapper": &wrapperStub{Venue: stub},
	} {
		t.Run(name, func(t *testing.T) {
			if Underlying(exchange) != any(stub) {
				t.Fatalf("Underlying = %T, want the adapter", Underlying(exchange))
			}
			if VenueID(exchange) != "feedonly" {
				t.Fatalf("VenueID = %q", VenueID(exchange))
			}
			// the wrapper carries only the core methods: asserting on it directly proves nothing
			if _, carries := exchange.(banexg.OrderTrader); carries {
				t.Fatal("test premise: nothing in the chain implements OrderTrader")
			}
			if Supports[banexg.OrderTrader](exchange) {
				t.Fatal("Supports[OrderTrader] must be false for a data-only venue")
			}
			if capability, ok := Capability[banexg.OrderTrader](exchange); ok || capability != nil {
				t.Fatalf("Capability[OrderTrader] = %v, %v; want none", capability, ok)
			}
			capability, err := Require[banexg.OrderTrader](exchange)
			if capability != nil {
				t.Fatalf("Require returned a capability with an error: %v", capability)
			}
			assertVenueNotSupported(t, err, "OrderTrader", "feedonly")
			for _, missing := range []bool{
				Supports[banexg.PositionFetcher](exchange), Supports[banexg.LeverageBrackets](exchange),
				Supports[banexg.TickerFetcher](exchange), Supports[banexg.LastPriceFetcher](exchange),
				Supports[banexg.BalanceFetcher](exchange), Supports[banexg.FundingFetcher](exchange),
				Supports[banexg.OrderBookFetcher](exchange), Supports[banexg.OHLCVWatcher](exchange),
				Supports[banexg.OrderFetcher](exchange), Supports[banexg.OrderEditor](exchange),
				Supports[banexg.LeverageSetter](exchange), Supports[banexg.IncomeFetcher](exchange),
				Supports[banexg.MyTradeWatcher](exchange), Supports[banexg.MarkPriceWatcher](exchange),
			} {
				if missing {
					t.Fatal("a capability the adapter lacks was reported as supported")
				}
			}
			_, err = Require[banexg.LeverageBrackets](exchange)
			assertVenueNotSupported(t, err, "LeverageBrackets", "feedonly")
			_, err = Require[banexg.BalanceFetcher](exchange)
			assertVenueNotSupported(t, err, "BalanceFetcher", "feedonly")

			// what the venue has still works through the wrappers
			if !Supports[banexg.OHLCVFetcher](exchange) {
				t.Fatal("Supports[OHLCVFetcher] must be true")
			}
			fetcher, err := Require[banexg.OHLCVFetcher](exchange)
			if err != nil {
				t.Fatal(err)
			}
			before := stub.ohlcvCalls
			if bars, err := fetcher.FetchOHLCV("A", "1d", 0, 1, nil); err != nil || len(bars) != 1 || stub.ohlcvCalls != before+1 {
				t.Fatalf("FetchOHLCV through the wrapper = %v, %v", bars, err)
			}
		})
	}
}

// tickerVenueStub serves klines and tickers, but has no dedicated last-price endpoint.
type tickerVenueStub struct {
	feedVenueStub
	tickerCalls int
}

func (v *tickerVenueStub) FetchTicker(symbol string, _ map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	return &banexg.Ticker{Symbol: symbol, Last: 7}, nil
}

func (v *tickerVenueStub) FetchTickers(symbols []string, _ map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	v.tickerCalls++
	res := make([]*banexg.Ticker, 0, len(symbols))
	for _, symbol := range symbols {
		res = append(res, &banexg.Ticker{Symbol: symbol, Last: 7})
	}
	return res, nil
}

func TestLastPricesFallBackToRealTickersOnly(t *testing.T) {
	stub := &tickerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "tick"}}}
	if Supports[banexg.LastPriceFetcher](stub) {
		t.Fatal("the adapter has no last-price source of its own")
	}
	prices, err := banexg.LastPrices(stub, []string{"A"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(prices) != 1 || prices[0].Symbol != "A" || prices[0].Price != 7 || stub.tickerCalls != 1 {
		t.Fatalf("derived last prices = %+v after %d ticker calls", prices, stub.tickerCalls)
	}
	// without tickers there is nothing to derive from
	if _, err = banexg.LastPrices(&feedVenueStub{bareVenueStub: bareVenueStub{id: "feedonly"}}, []string{"A"}, nil); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("last prices without tickers = %v, want CodeNotSupport", err)
	}
}

func TestCapabilityReturnsTheOutermostImplementer(t *testing.T) {
	stub := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "brk"}}}
	fence := &fenceStub{Venue: stub}
	for name, exchange := range map[string]banexg.Venue{
		"fence":           fence,
		"wrapper > fence": &wrapperStub{Venue: fence},
	} {
		t.Run(name, func(t *testing.T) {
			fence.orders, stub.created = nil, nil
			if Underlying(exchange) != any(stub) {
				t.Fatalf("Underlying = %T, want the adapter behind every wrapper", Underlying(exchange))
			}
			trader, ok := Capability[banexg.OrderTrader](exchange)
			if !ok {
				t.Fatal("a capable adapter behind an intercepting wrapper must report OrderTrader")
			}
			if trader != banexg.OrderTrader(fence) {
				t.Fatalf("Capability returned %T, want the outermost implementer so the intercepting fence stays in the call path", trader)
			}
			if _, err := trader.CreateOrder("A", "limit", "buy", 1, 1, nil); err != nil {
				t.Fatal(err)
			}
			if len(fence.orders) != 1 || len(stub.created) != 1 {
				t.Fatalf("order reached fence %d times and adapter %d times, want 1/1", len(fence.orders), len(stub.created))
			}
			if required, err := Require[banexg.OrderTrader](exchange); err != nil || required != trader {
				t.Fatalf("Require = %v, %v", required, err)
			}
		})
	}

	// the same wrapper around a venue that cannot trade gains nothing by carrying the method
	weak := &fenceStub{Venue: &feedVenueStub{bareVenueStub: bareVenueStub{id: "feedonly"}}}
	if Supports[banexg.OrderTrader](weak) || Supports[banexg.OrderTrader](&wrapperStub{Venue: weak}) {
		t.Fatal("an intercepting wrapper must not add a capability the adapter lacks")
	}
	_, err := Require[banexg.OrderTrader](weak)
	assertVenueNotSupported(t, err, "OrderTrader", "feedonly")
}

func TestCapabilityHelpersHandleNilAndMetadataFreeExchanges(t *testing.T) {
	if Supports[banexg.OHLCVFetcher](nil) {
		t.Fatal("a nil exchange supports nothing")
	}
	_, err := Require[banexg.OHLCVFetcher](nil)
	if !IsNotSupported(err) || !strings.Contains(err.Short(), "OHLCVFetcher is not supported by venue") {
		t.Fatalf("Require on nil = %v", err)
	}
	if VenueID(nil) != "" || Underlying(nil) != nil {
		t.Fatal("nil helpers must stay nil/empty")
	}
	// Info on a stub with a nil embedded interface panics: VenueID reports "" instead
	if got := VenueID(&symbolMarketStub{}); got != "" {
		t.Fatalf("VenueID of an exchange without metadata = %q, want empty", got)
	}
	if IsNotSupported(nil) || IsNotSupported(errs.NewMsg(errs.CodeParamInvalid, "x")) {
		t.Fatal("IsNotSupported must only match CodeNotSupport")
	}
	if err := NotSupported(nil, "Thing"); err.Code != errs.CodeNotSupport || !strings.Contains(err.Short(), "Thing is not supported by venue") {
		t.Fatalf("NotSupported = %v", err)
	}
}
