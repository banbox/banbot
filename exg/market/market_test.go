package market

import (
	"slices"
	"strings"
	"testing"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// bareVenueStub implements banexg.Venue only: no market data, no trading. The embedded interface is nil, so a
// call to any Venue method the stub does not define panics, which is what the honest-capability tests rely on.
type bareVenueStub struct {
	banexg.Venue
	id         string
	marketType string
	closed     int
	netOff     bool
}

func (v *bareVenueStub) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: v.id, MarketType: v.marketType}
}
func (v *bareVenueStub) SetNetDisable(off bool) { v.netOff = off }
func (v *bareVenueStub) Close() *errs.Error     { v.closed++; return nil }

// feedVenueStub is a data venue: Venue + OHLCV.
type feedVenueStub struct {
	bareVenueStub
	ohlcvCalls int
}

func (v *feedVenueStub) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	v.ohlcvCalls++
	return []*banexg.Kline{{Time: 1}}, nil
}

// brokerVenueStub is a data venue that can also trade.
type brokerVenueStub struct {
	feedVenueStub
	created []string
}

func (v *brokerVenueStub) CreateOrder(symbol, _, _ string, _, _ float64, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	v.created = append(v.created, symbol)
	return &banexg.Order{Symbol: symbol}, nil
}

func (v *brokerVenueStub) CancelOrder(id string, symbol string, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}

// orderOnlyVenueStub can trade but serves no klines.
type orderOnlyVenueStub struct{ bareVenueStub }

func (v *orderOnlyVenueStub) CreateOrder(symbol, _, _ string, _, _ float64, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{Symbol: symbol}, nil
}

func (v *orderOnlyVenueStub) CancelOrder(id string, symbol string, _ map[string]interface{}) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}

type venueCall struct {
	name    string
	options map[string]interface{}
	venue   banexg.Venue
}

// venueFactory is a MarketOptions.New that hands out one fresh stub per call and records the calls.
type venueFactory struct {
	calls []venueCall
	build map[string]func(id string) banexg.Venue
}

func (f *venueFactory) New(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
	build := f.build[name]
	if build == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown test venue %s", name)
	}
	venue := build(name)
	f.calls = append(f.calls, venueCall{name: name, options: options, venue: venue})
	return venue, nil
}

func (f *venueFactory) count(name string) int {
	n := 0
	for _, call := range f.calls {
		if call.name == name {
			n++
		}
	}
	return n
}

func brokerBuilder(id string) banexg.Venue {
	return &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: id}}}
}

func feedBuilder(id string) banexg.Venue {
	return &feedVenueStub{bareVenueStub: bareVenueStub{id: id}}
}

func TestNewMarketsSharesOneSessionPerVenueOptionsAndType(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder}}
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{
		"alpha": {Venue: "fakex", Type: banexg.MarketLinear, Quote: []string{"USDT"}},
		"beta":  {Venue: "fakex", Type: banexg.MarketLinear, Quote: []string{"USDC"}},
		"gamma": {Venue: "fakex", Type: banexg.MarketSpot},
		"delta": {Venue: "fakex", Type: banexg.MarketLinear, Options: map[string]interface{}{"timeout": 5}},
	}}
	markets, err := NewMarkets(cfg, MarketOptions{New: factory.New, NetDisable: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := markets.Labels(); !slices.Equal(got, []string{"alpha", "beta", "delta", "gamma"}) {
		t.Fatalf("labels = %v, want sorted labels", got)
	}
	alpha, beta, gamma, delta := markets.Get("alpha"), markets.Get("beta"), markets.Get("gamma"), markets.Get("delta")
	if alpha.Data != beta.Data || alpha.Trade != beta.Trade || alpha.Data != alpha.Trade {
		t.Fatalf("markets with equal venue, options and type must share one session: alpha=%p/%p beta=%p/%p",
			alpha.Data, alpha.Trade, beta.Data, beta.Trade)
	}
	if gamma.Data == alpha.Data {
		t.Fatal("a different market type must get its own session")
	}
	if delta.Data == alpha.Data {
		t.Fatal("different venue options must get their own session")
	}
	if factory.count("fakex") != 3 || len(markets.Venues()) != 3 {
		t.Fatalf("factory calls = %d, venues = %d, want 3 sessions (linear, spot, linear+options)", factory.count("fakex"), len(markets.Venues()))
	}
	if alpha.Data.Type != banexg.MarketLinear || gamma.Data.Type != banexg.MarketSpot || alpha.Data.ID != "fakex" {
		t.Fatalf("session identity = %q/%q id %q", alpha.Data.Type, gamma.Data.Type, alpha.Data.ID)
	}
	if alpha.Data.Key == gamma.Data.Key || alpha.Data.Key == delta.Data.Key {
		t.Fatalf("session keys must differ: %q %q %q", alpha.Data.Key, gamma.Data.Key, delta.Data.Key)
	}
	for _, call := range factory.calls {
		if !call.venue.(*brokerVenueStub).netOff {
			t.Fatal("NetDisable was not applied to a created session")
		}
	}
	if got := factory.calls[0].options[banexg.OptMarketType]; got != banexg.MarketLinear {
		t.Fatalf("session market type option = %v, want linear", got)
	}
	if len(markets.DataVenues()) != 3 || len(markets.TradeVenues()) != 3 {
		t.Fatalf("data venues = %d, trade venues = %d, want 3/3", len(markets.DataVenues()), len(markets.TradeVenues()))
	}
	if got := markets.OnVenue("fakex"); len(got) != 4 {
		t.Fatalf("OnVenue(fakex) = %d markets, want 4", len(got))
	}
	// profile defaults to the label; the instrument filter is copied
	if alpha.Profile != "alpha" || !slices.Equal(alpha.Quotes, []string{"USDT"}) {
		t.Fatalf("alpha profile/quotes = %q/%v", alpha.Profile, alpha.Quotes)
	}

	markets.Close()
	markets.Close()
	for _, call := range factory.calls {
		if got := call.venue.(*brokerVenueStub).closed; got != 1 {
			t.Fatalf("session closed %d times, want exactly once", got)
		}
	}
}

func TestNewMarketsTwoMarketsOfEqualTypeUseOneFactoryCall(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder}}
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{
		"one": {Venue: "fakex", Type: banexg.MarketSpot},
		"two": {Venue: "fakex", Type: banexg.MarketSpot},
	}}
	markets, err := NewMarkets(cfg, MarketOptions{New: factory.New})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	if len(factory.calls) != 1 {
		t.Fatalf("factory calls = %d, want 1", len(factory.calls))
	}
	if len(markets.Venues()) != 1 {
		t.Fatalf("venues = %d, want 1", len(markets.Venues()))
	}
	if markets.Get("one").DataExchange() != markets.Get("two").DataExchange() {
		t.Fatal("the two markets must use the same exchange object")
	}
}

func TestNewMarketsDataVenueDiffersFromBroker(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"feed": feedBuilder, "brk": brokerBuilder}}
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{
		"us_stock": {Data: "feed", Broker: "brk", Profile: "us_stock"},
	}}
	markets, err := NewMarkets(cfg, MarketOptions{New: factory.New})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	market := markets.Get("us_stock")
	if !market.CanTrade() {
		t.Fatal("a market with a broker must be tradable")
	}
	trade, err := market.TradeExchange()
	if err != nil {
		t.Fatal(err)
	}
	data := market.DataExchange()
	if data == trade {
		t.Fatal("data and trade exchange must be different sessions")
	}
	if exgvenue.VenueID(data) != "feed" || exgvenue.VenueID(trade) != "brk" {
		t.Fatalf("venue ids = %q/%q, want feed/brk", exgvenue.VenueID(data), exgvenue.VenueID(trade))
	}
	if market.DataVenueID() != "feed" || market.TradeVenueID() != "brk" {
		t.Fatalf("market venue ids = %q/%q", market.DataVenueID(), market.TradeVenueID())
	}
	if _, ok := exgvenue.Underlying(data).(*feedVenueStub); !ok {
		t.Fatalf("data adapter = %T, want the feed stub", exgvenue.Underlying(data))
	}
	if _, ok := exgvenue.Underlying(trade).(*brokerVenueStub); !ok {
		t.Fatalf("trade adapter = %T, want the broker stub", exgvenue.Underlying(trade))
	}
	if market.PaperExchange() != trade {
		t.Fatal("simulated fills must use the broker's rules when there is a broker")
	}
	// the data venue cannot trade, and says so
	if exgvenue.Supports[banexg.OrderTrader](data) {
		t.Fatal("the data venue must not report OrderTrader")
	}
	if !exgvenue.Supports[banexg.OrderTrader](trade) || !exgvenue.Supports[banexg.OHLCVFetcher](data) {
		t.Fatal("capabilities of the two sessions were not resolved from their adapters")
	}
	if got := markets.Refs(); len(got) != 1 || got[0] != (core.MarketRef{Label: "us_stock", Profile: "us_stock", DataVenue: "feed", TradeVenue: "brk"}) {
		t.Fatalf("refs = %+v", got)
	}
	if len(markets.DataVenues()) != 1 || markets.DataVenues()[0].ID != "feed" ||
		len(markets.TradeVenues()) != 1 || markets.TradeVenues()[0].ID != "brk" {
		t.Fatalf("data/trade venues = %+v / %+v", markets.DataVenues(), markets.TradeVenues())
	}
	if len(markets.OnVenue("feed")) != 1 || len(markets.OnVenue("brk")) != 1 || len(markets.OnVenue("none")) != 0 {
		t.Fatal("OnVenue must find the market under both of its venues only")
	}
}

func TestNewMarketsDataOnlyMarketCannotTrade(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"feed": feedBuilder}}
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{"cn_stock": {Data: "feed"}}}
	markets, err := NewMarkets(cfg, MarketOptions{New: factory.New})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	market := markets.Get("cn_stock")
	if market.CanTrade() {
		t.Fatal("a market without a broker must not be tradable")
	}
	if market.TradeVenueID() != "" || market.Trade != nil {
		t.Fatalf("trade venue = %q, want none", market.TradeVenueID())
	}
	exchange, err := market.TradeExchange()
	if exchange != nil || err == nil {
		t.Fatalf("TradeExchange = %v, %v; want a typed error", exchange, err)
	}
	if !exgvenue.IsNotSupported(err) || err.Code != errs.CodeNotSupport {
		t.Fatalf("error code = %d, want CodeNotSupport", err.Code)
	}
	if !strings.Contains(err.Short(), "cn_stock") {
		t.Fatalf("error %q does not name the market", err.Short())
	}
	if market.PaperExchange() != market.DataExchange() || market.DataExchange() == nil {
		t.Fatal("simulated fills of a data-only market use the data venue")
	}
	if _, err = markets.AccountExchange(config.DefAcc); !exgvenue.IsNotSupported(err) {
		t.Fatalf("AccountExchange without any broker = %v, want not supported", err)
	}
	if len(markets.TradeVenues()) != 0 {
		t.Fatalf("trade venues = %d, want 0", len(markets.TradeVenues()))
	}
	var none *MarketCtx
	if _, err = none.TradeExchange(); !exgvenue.IsNotSupported(err) {
		t.Fatalf("nil market TradeExchange = %v, want not supported", err)
	}
}

func TestNewMarketsRejectsVenuesWithoutTheNeededCapability(t *testing.T) {
	bare := func(id string) banexg.Venue { return &bareVenueStub{id: id} }
	orderOnly := func(id string) banexg.Venue { return &orderOnlyVenueStub{bareVenueStub{id: id}} }
	cases := []struct {
		name   string
		market *config.MarketConfig
		want   []string
	}{
		{"data venue without klines", &config.MarketConfig{Data: "bare"},
			[]string{"markets.m", "data venue bare", "OHLCVFetcher is not supported by venue bare"}},
		{"venue that trades but has no klines", &config.MarketConfig{Venue: "orders"},
			[]string{"markets.m", "OHLCVFetcher is not supported by venue orders"}},
		{"broker without orders", &config.MarketConfig{Data: "feed", Broker: "feed2"},
			[]string{"markets.m", "broker feed2", "OrderTrader is not supported by venue feed2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			factory := &venueFactory{build: map[string]func(string) banexg.Venue{
				"bare": bare, "orders": orderOnly, "feed": feedBuilder, "feed2": feedBuilder}}
			markets, err := NewMarkets(&config.Config{Markets: map[string]*config.MarketConfig{"m": tc.market}},
				MarketOptions{New: factory.New})
			if err == nil || markets != nil {
				t.Fatalf("NewMarkets = %v, %v; want a capability error", markets, err)
			}
			if err.Code != errs.CodeNotSupport {
				t.Fatalf("error code = %d (%s), want CodeNotSupport", err.Code, err.Short())
			}
			for _, part := range tc.want {
				if !strings.Contains(err.Short(), part) {
					t.Fatalf("error %q does not contain %q", err.Short(), part)
				}
			}
			// sessions created before the failure are released
			for _, call := range factory.calls {
				closed := 0
				switch venue := call.venue.(type) {
				case *bareVenueStub:
					closed = venue.closed
				case *orderOnlyVenueStub:
					closed = venue.closed
				case *feedVenueStub:
					closed = venue.closed
				}
				if closed != 1 {
					t.Fatalf("session %s closed %d times after the failed construction, want 1", call.name, closed)
				}
			}
		})
	}
}

func TestNewMarketsReportsConfigurationAndFactoryErrors(t *testing.T) {
	if _, err := NewMarkets(nil, MarketOptions{}); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("nil config error = %v, want ErrBadConfig", err)
	}
	if _, err := NewMarkets(&config.Config{}, MarketOptions{}); err == nil || !strings.Contains(err.Short(), "`markets` is required") {
		t.Fatalf("empty markets error = %v", err)
	}
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{}}
	_, err := NewMarkets(&config.Config{Markets: map[string]*config.MarketConfig{"m": {}}}, MarketOptions{New: factory.New})
	if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "markets.m: a data venue is required") {
		t.Fatalf("missing data venue error = %v", err)
	}
	_, err = NewMarkets(&config.Config{Markets: map[string]*config.MarketConfig{"m": {Venue: "ghost"}}}, MarketOptions{New: factory.New})
	if err == nil || err.Code != errs.CodeParamInvalid || !strings.Contains(err.Short(), "markets.m: create venue ghost") {
		t.Fatalf("factory error = %v, want it wrapped with the market and venue", err)
	}
}

func TestMarketCtxAcceptsAppliesTheInstrumentFilter(t *testing.T) {
	open := &MarketCtx{Label: "open"}
	if !open.Accepts(banexg.AssetStock, "spot", false, "USD", "") {
		t.Fatal("a market without a filter accepts everything")
	}
	var none *MarketCtx
	if none.Accepts("", "", false, "", "") {
		t.Fatal("a nil market accepts nothing")
	}
	perp := &MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Assets: []string{banexg.AssetCrypto},
		Kinds: []string{"perp"}, Quotes: []string{"USDT", "USDC"}, Settles: []string{"USDT"}}
	cases := []struct {
		name                       string
		asset, kind, quote, settle string
		want                       bool
	}{
		{"match", banexg.AssetCrypto, "perp", "USDT", "USDT", true},
		{"second quote", banexg.AssetCrypto, "perp", "USDC", "USDT", true},
		{"unknown settle passes the settle check", banexg.AssetCrypto, "perp", "USDT", "", true},
		{"spot kind in a perp market", banexg.AssetCrypto, "spot", "USDT", "USDT", false},
		{"other asset", banexg.AssetStock, "perp", "USDT", "USDT", false},
		{"other kind", banexg.AssetCrypto, "future", "USDT", "USDT", false},
		{"other quote", banexg.AssetCrypto, "perp", "BTC", "USDT", false},
		{"empty quote is not in the list", banexg.AssetCrypto, "perp", "", "USDT", false},
		{"other settle", banexg.AssetCrypto, "perp", "USDT", "USDC", false},
	}
	for _, tc := range cases {
		if got := perp.Accepts(tc.asset, tc.kind, false, tc.quote, tc.settle); got != tc.want {
			t.Errorf("%s: Accepts = %v, want %v", tc.name, got, tc.want)
		}
	}
	// without explicit kinds the venue market type bounds the contract forms
	byType := []struct {
		marketType string
		kind       string
		want       bool
	}{
		{banexg.MarketSpot, "spot", true}, {banexg.MarketSpot, "perp", false},
		{banexg.MarketMargin, "spot", true}, {banexg.MarketMargin, "perp", false},
		{banexg.MarketLinear, "perp", true}, {banexg.MarketLinear, "future", true}, {banexg.MarketLinear, "spot", false},
		{banexg.MarketInverse, "future", true}, {banexg.MarketInverse, "option", false},
		{banexg.MarketOption, "option", true}, {banexg.MarketOption, "spot", false},
		{"", "option", true},
	}
	for _, tc := range byType {
		market := &MarketCtx{Label: "m", Type: tc.marketType}
		if got := market.Accepts(banexg.AssetCrypto, tc.kind, tc.marketType == banexg.MarketInverse, "USDT", "USDT"); got != tc.want {
			t.Errorf("type %q kind %s: Accepts = %v, want %v", tc.marketType, tc.kind, got, tc.want)
		}
	}
	// linear and inverse markets of one venue must not claim each other's contracts
	linear := &MarketCtx{Label: "l", Type: banexg.MarketLinear}
	inverse := &MarketCtx{Label: "i", Type: banexg.MarketInverse}
	for _, kind := range []string{"perp", "future"} {
		if linear.Accepts(banexg.AssetCrypto, kind, true, "USD", "BTC") || !linear.Accepts(banexg.AssetCrypto, kind, false, "USDT", "USDT") {
			t.Errorf("linear %s: must accept linear contracts only", kind)
		}
		if inverse.Accepts(banexg.AssetCrypto, kind, false, "USDT", "USDT") || !inverse.Accepts(banexg.AssetCrypto, kind, true, "USD", "BTC") {
			t.Errorf("inverse %s: must accept inverse contracts only", kind)
		}
	}
	explicit := &MarketCtx{Label: "m", Type: banexg.MarketSpot, Kinds: []string{"perp"}}
	if !explicit.Accepts(banexg.AssetCrypto, "perp", false, "USDT", "USDT") || explicit.Accepts(banexg.AssetCrypto, "spot", false, "USDT", "") {
		t.Fatal("explicit kinds override the market type")
	}
}

func TestMarketCtxParamsAndCalendars(t *testing.T) {
	market := &MarketCtx{Label: "crypto", Type: banexg.MarketLinear}
	in := map[string]interface{}{"limit": 5}
	out := market.Params(in)
	if out[banexg.ParamMarket] != banexg.MarketLinear || out["limit"] != 5 {
		t.Fatalf("params = %v, want the market type added", out)
	}
	if _, leaked := in[banexg.ParamMarket]; leaked {
		t.Fatal("Params must not modify its argument")
	}
	if got := market.Params(map[string]interface{}{banexg.ParamMarket: banexg.MarketSpot}); got[banexg.ParamMarket] != banexg.MarketSpot {
		t.Fatalf("an explicit market param must win, got %v", got[banexg.ParamMarket])
	}
	if got := (&MarketCtx{}).Params(nil); got == nil || len(got) != 0 {
		t.Fatalf("typeless market params = %v, want an empty non-nil map", got)
	}
	market.AddCalendar("XSHG")
	market.AddCalendar("NYSE")
	market.AddCalendar("XSHG")
	market.AddCalendar("")
	if got := market.Calendars(); !slices.Equal(got, []string{"NYSE", "XSHG"}) {
		t.Fatalf("calendars = %v, want sorted distinct ids", got)
	}
}

func TestMarketsSelectAndSole(t *testing.T) {
	spot := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "fakex", marketType: banexg.MarketSpot}}}
	linear := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "fakex", marketType: banexg.MarketLinear}}}
	one := MarketsOf(spot)
	if got := one.Labels(); !slices.Equal(got, []string{"fakex_spot"}) {
		t.Fatalf("MarketsOf labels = %v, want [fakex_spot]", got)
	}
	sole, err := one.Sole("download")
	if err != nil || sole != one.Get("fakex_spot") || sole != one.First() {
		t.Fatalf("Sole on one market = %v, %v", sole, err)
	}

	two := MarketsOf(spot, nil, linear)
	if got := two.Labels(); !slices.Equal(got, []string{"fakex_linear", "fakex_spot"}) {
		t.Fatalf("MarketsOf labels = %v, want label order", got)
	}
	if two.Len() != 2 || two.First().Label != "fakex_linear" {
		t.Fatalf("len/first = %d/%s", two.Len(), two.First().Label)
	}
	_, err = two.Sole("download")
	if err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("Sole with two markets = %v, want a not-supported error", err)
	}
	for _, part := range []string{"download", "2", "fakex_linear, fakex_spot"} {
		if !strings.Contains(err.Short(), part) {
			t.Fatalf("Sole error %q does not contain %q", err.Short(), part)
		}
	}
	if _, err = (&Markets{}).Sole("download"); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("Sole on an empty set = %v, want ErrBadConfig", err)
	}
	var unset *Markets
	if unset.First() != nil || unset.Len() != 0 || unset.Get("x") != nil || unset.List() != nil {
		t.Fatal("a nil set must behave as empty")
	}

	all, err := two.Select()
	if err != nil || len(all) != 2 {
		t.Fatalf("Select() = %d markets, %v; want every market", len(all), err)
	}
	picked, err := two.Select("fakex_spot", "fakex_linear")
	if err != nil || len(picked) != 2 || picked[0].Label != "fakex_spot" || picked[1].Label != "fakex_linear" {
		t.Fatalf("Select keeps the requested order, got %v, %v", picked, err)
	}
	_, err = two.Select("fakex_spot", "ghost")
	if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), `unknown market "ghost"`) ||
		!strings.Contains(err.Short(), "fakex_linear, fakex_spot") {
		t.Fatalf("Select with an unknown label = %v", err)
	}
}

func TestMarketsOfBindsDataAndTradeToTheGivenExchange(t *testing.T) {
	stub := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "fakex", marketType: banexg.MarketLinear}}}
	exchange := stub
	typeless := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "plain"}}}
	markets := MarketsOf(exchange, typeless)
	market := markets.Get("fakex_linear")
	if market == nil || markets.Get("plain") == nil {
		t.Fatalf("labels = %v, want fakex_linear and plain", markets.Labels())
	}
	trade, err := market.TradeExchange()
	if err != nil || trade != exchange || market.DataExchange() != exchange || market.Data != market.Trade {
		t.Fatalf("MarketsOf must use the exchange as data and trade venue: %v, %v", trade, err)
	}
	if market.Type != banexg.MarketLinear || market.Profile != "" || !market.TradedBy(config.DefAcc) || market.TradedBy("other") {
		t.Fatalf("market = type %q profile %q accounts %v", market.Type, market.Profile, market.Accounts)
	}
	if len(markets.Venues()) != 2 {
		t.Fatalf("venues = %d, want 2", len(markets.Venues()))
	}
	refs := markets.Refs()
	want := []core.MarketRef{
		{Label: "fakex_linear", DataVenue: "fakex", TradeVenue: "fakex", Type: banexg.MarketLinear},
		{Label: "plain", DataVenue: "plain", TradeVenue: "plain"},
	}
	if !slices.Equal(refs, want) {
		t.Fatalf("refs = %+v, want %+v", refs, want)
	}
	// a set over caller-owned sessions closes nothing
	markets.Close()
	if stub.closed != 0 {
		t.Fatalf("MarketsOf set closed a caller-owned session %d times", stub.closed)
	}
}

func TestMarketsAddMarketSharesSessionsAndReplacesLabels(t *testing.T) {
	feed := &feedVenueStub{bareVenueStub: bareVenueStub{id: "feed"}}
	broker := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "brk"}}}
	set := &Markets{}
	if set.AddMarket(nil, feed, nil) != nil || set.AddMarket(&MarketCtx{Label: "x"}, nil, nil) != nil {
		t.Fatal("AddMarket without a context or a data exchange must add nothing")
	}
	us := set.AddMarket(&MarketCtx{Label: "us", Profile: "us_stock", Accounts: []string{"main"}}, feed, broker)
	cn := set.AddMarket(&MarketCtx{Label: "cn"}, feed, nil)
	if us.Data != cn.Data {
		t.Fatal("markets over the same exchange object must share its session")
	}
	if len(set.Venues()) != 2 || !slices.Equal(set.Labels(), []string{"cn", "us"}) {
		t.Fatalf("venues = %d labels = %v", len(set.Venues()), set.Labels())
	}
	if cn.CanTrade() || !us.CanTrade() || cn.Profile != "" || us.Profile != "us_stock" {
		t.Fatalf("cn tradable %v profile %q; us tradable %v profile %q", cn.CanTrade(), cn.Profile, us.CanTrade(), us.Profile)
	}
	replaced := set.AddMarket(&MarketCtx{Label: "cn", Profile: "cn_stock"}, feed, nil)
	if set.Len() != 2 || set.Get("cn") != replaced {
		t.Fatalf("re-adding a label must replace it: len %d", set.Len())
	}
}

func TestMarketsAccountExchange(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"feed": feedBuilder, "brk": brokerBuilder, "brk2": brokerBuilder}}
	cfg := &config.Config{
		Markets: map[string]*config.MarketConfig{
			"cn": {Data: "feed"},
			"hk": {Data: "feed", Broker: "brk2"},
			"us": {Data: "feed", Broker: "brk"},
			"uz": {Venue: "brk"},
		},
		Accounts: map[string]*config.AccountConfig{
			"main":   {Venue: "brk", Prod: &config.ApiSecretConfig{APIKey: "k"}},
			"second": {Venue: "brk2", Prod: &config.ApiSecretConfig{APIKey: "k2"}},
			"viewer": {Venue: "brk", NoTrade: true},
		},
	}
	live, err := NewMarkets(cfg, MarketOptions{New: factory.New, RealAccounts: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(live.Close)
	if got := live.Get("us").Accounts; !slices.Equal(got, []string{"main"}) {
		t.Fatalf("us accounts = %v, want [main] (a no-trade account does not trade)", got)
	}
	if got := live.Get("hk").Accounts; !slices.Equal(got, []string{"second"}) {
		t.Fatalf("hk accounts = %v, want [second]", got)
	}
	if got := live.Get("cn").Accounts; len(got) != 0 {
		t.Fatalf("a market without a broker has no live accounts, got %v", got)
	}
	exchange, err := live.AccountExchange("main")
	if err != nil {
		t.Fatal(err)
	}
	want, _ := live.Get("us").TradeExchange()
	if exchange != want || exgvenue.VenueID(exchange) != "brk" {
		t.Fatalf("account venue = %q, want the brk session", exgvenue.VenueID(exchange))
	}
	// us and uz share the broker session only when their options match; either way the account has one venue id
	if exchange, err = live.AccountExchange("second"); err != nil || exgvenue.VenueID(exchange) != "brk2" {
		t.Fatalf("second account venue = %q, %v", exgvenue.VenueID(exchange), err)
	}
	for _, name := range []string{"viewer", "ghost"} {
		_, err = live.AccountExchange(name)
		if !exgvenue.IsNotSupported(err) || !strings.Contains(err.Short(), "account "+name+" has no trading venue") {
			t.Fatalf("AccountExchange(%s) = %v, want a typed error naming the account", name, err)
		}
	}

	// dry run / backtest: one paper account trades every market, so it has no single venue with two brokers
	paper, err := NewMarkets(cfg, MarketOptions{New: factory.New})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(paper.Close)
	for _, market := range paper.List() {
		if !slices.Equal(market.Accounts, []string{config.DefAcc}) {
			t.Fatalf("paper accounts of %s = %v, want [%s]", market.Label, market.Accounts, config.DefAcc)
		}
	}
	_, err = paper.AccountExchange(config.DefAcc)
	if !exgvenue.IsNotSupported(err) || !strings.Contains(err.Short(), "several venues") ||
		!strings.Contains(err.Short(), "brk") || !strings.Contains(err.Short(), "brk2") {
		t.Fatalf("paper account over two brokers = %v, want a several-venues error", err)
	}

	single := MarketsOf(&brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "solo"}}})
	if exchange, err = single.AccountExchange(config.DefAcc); err != nil || exgvenue.VenueID(exchange) != "solo" {
		t.Fatalf("paper account of a single-venue set = %q, %v", exgvenue.VenueID(exchange), err)
	}
}

// fenceStub is a runtime wrapper installed around a shared session: it intercepts CreateOrder.
type fenceStub struct {
	banexg.Venue
	orders []string
}

func (f *fenceStub) UnderlyingVenue() banexg.Venue { return f.Venue }

func (f *fenceStub) CreateOrder(symbol, odType, side string, amount, price float64, params map[string]interface{}) (*banexg.Order, *errs.Error) {
	f.orders = append(f.orders, symbol)
	return f.Venue.(banexg.OrderTrader).CreateOrder(symbol, odType, side, amount, price, params)
}

func TestMarketsRebindSwapsOneSessionInACopy(t *testing.T) {
	feed := &feedVenueStub{bareVenueStub: bareVenueStub{id: "feed"}}
	broker := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "brk"}}}
	set := &Markets{}
	set.AddMarket(&MarketCtx{Label: "us", Profile: "us_stock", Type: banexg.MarketSpot, Quotes: []string{"USD"}, Accounts: []string{"main"}}, feed, broker)
	set.AddMarket(&MarketCtx{Label: "cn", Accounts: []string{"main"}}, feed, nil)
	set.AddMarket(&MarketCtx{Label: "direct", Accounts: []string{"other"}}, broker, broker)
	set.Get("us").AddCalendar("NYSE")

	fence := &fenceStub{Venue: broker}
	bound := set.Rebind(broker, fence)
	if bound == set || bound.Len() != 3 || !slices.Equal(bound.Labels(), set.Labels()) {
		t.Fatalf("Rebind must return a copy with the same markets, labels %v", bound.Labels())
	}
	us, direct, cn := bound.Get("us"), bound.Get("direct"), bound.Get("cn")
	if trade, _ := us.TradeExchange(); trade != fence {
		t.Fatal("the market that traded on the old session must trade through the wrapper")
	}
	if us.DataExchange() != feed || cn.DataExchange() != feed || cn.CanTrade() {
		t.Fatal("sessions other than the rebound one must be untouched")
	}
	if direct.DataExchange() != fence || direct.Data != direct.Trade || direct.Trade != us.Trade {
		t.Fatal("every use of the old session must be swapped to the same new session")
	}
	if us.Profile != "us_stock" || us.Type != banexg.MarketSpot || !slices.Equal(us.Quotes, []string{"USD"}) ||
		!slices.Equal(us.Accounts, []string{"main"}) || !slices.Equal(us.Calendars(), []string{"NYSE"}) {
		t.Fatalf("market facts were lost by Rebind: %+v calendars %v", us, us.Calendars())
	}
	if len(bound.Venues()) != 2 || us.TradeVenueID() != "brk" {
		t.Fatalf("venues = %d trade id %q", len(bound.Venues()), us.TradeVenueID())
	}
	// the source set is unchanged
	if trade, _ := set.Get("us").TradeExchange(); trade != broker || set.Get("direct").DataExchange() != broker {
		t.Fatal("Rebind modified the source set")
	}
	// the account path reaches the wrapper too
	if exchange, err := bound.AccountExchange("main"); err != nil || exchange != fence {
		t.Fatalf("AccountExchange after Rebind = %v, %v; want the wrapper", exchange, err)
	}
	// a session that is not in the set changes nothing
	same := set.Rebind(fence, feed)
	if trade, _ := same.Get("us").TradeExchange(); trade != broker {
		t.Fatal("rebinding an unknown session must change nothing")
	}
	var unset *Markets
	if unset.Rebind(broker, fence) != nil {
		t.Fatal("Rebind of a nil set is nil")
	}
}

func TestMarketsPickSelectsByLabelOrSoleMarket(t *testing.T) {
	spot := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "fakex", marketType: banexg.MarketSpot}}}
	linear := &brokerVenueStub{feedVenueStub: feedVenueStub{bareVenueStub: bareVenueStub{id: "fakex", marketType: banexg.MarketLinear}}}
	one := MarketsOf(spot)
	if got, err := one.Pick("tool", "", "--market <label>"); err != nil || got != one.First() {
		t.Fatalf("Pick on one market = %v, %v", got, err)
	}
	if got, err := one.Pick("tool", "fakex_spot", "--market <label>"); err != nil || got != one.First() {
		t.Fatalf("Pick by label on one market = %v, %v", got, err)
	}
	two := MarketsOf(spot, nil, linear)
	if got, err := two.Pick("tool", "fakex_spot", "--market <label>"); err != nil || got != two.Get("fakex_spot") {
		t.Fatalf("Pick by label = %v, %v", got, err)
	}
	_, err := two.Pick("tool", "", "--market <label>")
	if err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("Pick without label on two markets = %v, want a not-supported error", err)
	}
	for _, part := range []string{"tool", "fakex_linear, fakex_spot", "--market <label>"} {
		if !strings.Contains(err.Short(), part) {
			t.Fatalf("Pick error %q does not contain %q", err.Short(), part)
		}
	}
	_, err = two.Pick("tool", "nope", "--market <label>")
	if err == nil || err.Code != errs.CodeParamInvalid || !strings.Contains(err.Short(), "fakex_linear, fakex_spot") {
		t.Fatalf("Pick with an unknown label = %v", err)
	}
	if _, err = (&Markets{}).Pick("tool", "", "--market <label>"); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("Pick on an empty set = %v, want ErrBadConfig", err)
	}
}

// config.TradeSessions (the static account binding) must partition the markets exactly as NewMarkets opens the
// sessions: markets are in one TradeSession iff they share one venue session.
func TestTradeSessionsMirrorTheOpenedSessions(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder, "feed": feedBuilder, "other": brokerBuilder}}
	cfg := &config.Config{Markets: map[string]*config.MarketConfig{
		"a_linear":   {Venue: "fakex", Type: banexg.MarketLinear, Quote: []string{"USDT"}},
		"b_linear":   {Venue: "fakex", Type: banexg.MarketLinear, Quote: []string{"USDC"}},
		"c_spot":     {Venue: "fakex", Type: banexg.MarketSpot},
		"d_options":  {Venue: "fakex", Type: banexg.MarketLinear, Options: map[string]interface{}{"timeout": 5}},
		"e_perp":     {Venue: "fakex", Type: banexg.MarketLinear, Kind: []string{"perp"}},
		"f_future":   {Venue: "fakex", Type: banexg.MarketLinear, Kind: []string{"future"}},
		"g_spotkind": {Venue: "fakex", Type: banexg.MarketLinear, Kind: []string{"spot"}},
		"h_default":  {Venue: "fakex"},
		"i_feed":     {Data: "feed"},
		"j_brk":      {Data: "feed", Broker: "other"},
	}}
	markets, err := NewMarkets(cfg, MarketOptions{New: factory.New, NetDisable: true, RealAccounts: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	var want [][]string
	for _, venue := range markets.TradeVenues() {
		var labels []string
		for _, market := range markets.TradeMarkets(venue.ID) {
			if market.Trade == venue {
				labels = append(labels, market.Label)
			}
		}
		want = append(want, labels)
	}
	var got [][]string
	for _, session := range cfg.TradeSessions() {
		got = append(got, session.Labels)
	}
	key := func(groups [][]string) string {
		parts := make([]string, len(groups))
		for i, g := range groups {
			parts[i] = strings.Join(g, ",")
		}
		slices.Sort(parts)
		return strings.Join(parts, "|")
	}
	if key(got) != key(want) {
		t.Fatalf("config.TradeSessions = %s, NewMarkets opened %s", key(got), key(want))
	}
}

// Spot and linear markets of one venue are two sessions; an account bound by market_type trades one of them, holds
// the credentials of its own session only, and resolves its own exchange.
func TestAccountsOfOneVenueTradeTheirOwnMarketType(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder}}
	cfg := &config.Config{
		Markets: map[string]*config.MarketConfig{
			"spot": {Venue: "fakex", Type: banexg.MarketSpot},
			"perp": {Venue: "fakex", Type: banexg.MarketLinear},
		},
		Accounts: map[string]*config.AccountConfig{
			"cash":    {Venue: "fakex", MarketType: banexg.MarketSpot, Prod: &config.ApiSecretConfig{APIKey: "k1"}},
			"futures": {Venue: "fakex", MarketType: banexg.MarketLinear, Prod: &config.ApiSecretConfig{APIKey: "k2"}},
		},
	}
	live, err := NewMarkets(cfg, MarketOptions{New: factory.New, RealAccounts: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(live.Close)
	if got := live.Get("spot").Accounts; !slices.Equal(got, []string{"cash"}) {
		t.Fatalf("spot accounts = %v", got)
	}
	if got := live.Get("perp").Accounts; !slices.Equal(got, []string{"futures"}) {
		t.Fatalf("perp accounts = %v", got)
	}
	for account, label := range map[string]string{"cash": "spot", "futures": "perp"} {
		exchange, exErr := live.AccountExchange(account)
		if exErr != nil {
			t.Fatalf("%s: %v", account, exErr)
		}
		if want, _ := live.Get(label).TradeExchange(); exchange != want {
			t.Fatalf("%s trades through the wrong session", account)
		}
	}
	// each session holds the credentials of its own account only
	for _, call := range factory.calls {
		creds, _ := call.options[banexg.OptAccCreds].(map[string]map[string]interface{})
		if len(creds) != 1 {
			t.Fatalf("session %v holds accounts %v, want one", call.options[banexg.OptMarketType], creds)
		}
		_, hasCash := creds["cash"]
		if (call.options[banexg.OptMarketType] == banexg.MarketSpot) != hasCash {
			t.Fatalf("session %v holds the wrong account: %v", call.options[banexg.OptMarketType], creds)
		}
	}
}
