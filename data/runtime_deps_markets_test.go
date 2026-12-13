package data

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

// marketTestVenue is a fake venue session: it only has an identity and records who asks it for K-lines.
type marketTestVenue struct {
	banexg.BanExchange
	info    *banexg.ExgInfo
	fetches bool
	asked   int
}

func (v *marketTestVenue) Info() *banexg.ExgInfo { return v.info }

func (v *marketTestVenue) GetNetDisable() bool { return false }

func (v *marketTestVenue) HasApi(string, string) bool {
	v.asked++
	return v.fetches
}

func testVenue(id, marketType string) *marketTestVenue {
	return &marketTestVenue{info: &banexg.ExgInfo{ID: id, MarketType: marketType}}
}

// testMarketCatalog returns a catalog that holds the instruments and is bound to the markets.
func testMarketCatalog(markets *exgmarket.Markets, instruments ...*orm.Instrument) *ormCatalog.Catalog {
	symbols := ormCatalog.NewCatalog()
	if len(instruments) > 0 {
		if err := symbols.SetInstruments(instruments); err != nil {
			panic(err)
		}
	}
	symbols.BindMarkets(markets)
	return symbols
}

type twoMarketFixture struct {
	alpha, beta                *marketTestVenue
	markets                    *exgmarket.Markets
	symbols                    *ormCatalog.Catalog
	deps                       *RuntimeDeps
	alphaIns, betaIns, outside *orm.Instrument
}

// newTwoMarketFixture is a runtime with two markets on two venues: a spot market on "alpha" and a linear
// market on "beta". outside is an instrument of a third venue: it belongs to no market of the runtime.
func newTwoMarketFixture(t *testing.T) *twoMarketFixture {
	t.Helper()
	f := &twoMarketFixture{
		alpha:    testVenue("alpha", banexg.MarketSpot),
		beta:     testVenue("beta", banexg.MarketLinear),
		alphaIns: &orm.Instrument{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: "AAA/USDT", Base: "AAA", Quote: "USDT"},
		betaIns:  &orm.Instrument{ID: 2, Scope: "beta", Kind: orm.KindPerp, Symbol: "BBB/USDT:USDT", Base: "BBB", Quote: "USDT", Settle: "USDT"},
		outside:  &orm.Instrument{ID: 3, Scope: "gamma", Kind: orm.KindSpot, Symbol: "CCC/USDT", Base: "CCC", Quote: "USDT"},
	}
	f.markets = exgmarket.MarketsOf(f.alpha, f.beta)
	f.symbols = testMarketCatalog(f.markets, f.alphaIns, f.betaIns, f.outside)
	f.alphaIns, f.betaIns, f.outside = f.symbols.BySID(1), f.symbols.BySID(2), f.symbols.BySID(3)
	f.deps = (&RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Symbols: f.symbols, Markets: f.markets},
	}).EnableScopes()
	return f
}

func TestRuntimeDepsForScopesToTheInstrumentsMarket(t *testing.T) {
	f := newTwoMarketFixture(t)
	deps := f.deps
	if got := deps.For(f.alphaIns).Venue(); got != banexg.BanExchange(f.alpha) {
		t.Fatalf("venue of the alpha instrument = %v, want alpha", exgvenue.VenueID(got))
	}
	if got := deps.For(f.betaIns).Venue(); got != banexg.BanExchange(f.beta) {
		t.Fatalf("venue of the beta instrument = %v, want beta", exgvenue.VenueID(got))
	}
	if got := deps.ForSymbol(f.betaIns.Symbol).Venue(); got != banexg.BanExchange(f.beta) {
		t.Fatalf("venue of the beta symbol = %v, want beta", exgvenue.VenueID(got))
	}
	for _, c := range []struct {
		ins          *orm.Instrument
		name, market string
	}{{f.alphaIns, "alpha", banexg.MarketSpot}, {f.betaIns, "beta", banexg.MarketLinear}} {
		name, market, err := deps.For(c.ins).ResolveIdentity()
		if err != nil || name != c.name || market != c.market {
			t.Fatalf("identity of %s = %q/%q (%v), want %q/%q", c.ins.Symbol, name, market, err, c.name, c.market)
		}
	}
	// the view of a market is cached and shares the runtime services
	view := deps.For(f.betaIns)
	if view == deps || view != deps.For(f.betaIns) || view != deps.ForMarket(f.markets.Get("beta_linear")) {
		t.Fatalf("the market view is not one cached view per market")
	}
	if view.Clock != deps.Clock || view.Core != deps.Core || view.Symbols != deps.Symbols {
		t.Fatalf("the market view does not share the runtime services")
	}
	// an unscoped view of a runtime with several markets names no venue
	if exchange := deps.Venue(); exchange != nil {
		t.Fatalf("unscoped venue = %v, want none", exgvenue.VenueID(exchange))
	}
	name, market, err := deps.ResolveIdentity()
	if err == nil || name != "" || market != "" {
		t.Fatalf("unscoped identity = %q/%q (%v), want the several-markets error", name, market, err)
	}
	if !strings.Contains(err.Error(), "alpha_spot") || !strings.Contains(err.Error(), "beta_linear") ||
		!strings.Contains(err.Error(), "per instrument") {
		t.Fatalf("unscoped identity error = %v, want it to name the markets and the per-instrument rule", err)
	}
	if name, market := deps.Identity(); name != "" || market != "" {
		t.Fatalf("unscoped hot-path identity = %q/%q, want empty", name, market)
	}
	// an instrument outside every market is served by no venue
	if got := deps.For(f.outside); got != deps || got.Venue() != nil {
		t.Fatalf("an instrument outside the markets got venue %v", exgvenue.VenueID(got.Venue()))
	}
}

func TestRuntimeDepsForKeepsMarketTypesOfOneVenueApart(t *testing.T) {
	spot, linear := testVenue("venue", banexg.MarketSpot), testVenue("venue", banexg.MarketLinear)
	markets := exgmarket.MarketsOf(spot, linear)
	spotIns := &orm.Instrument{ID: 1, Scope: "venue", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	perpIns := &orm.Instrument{ID: 2, Scope: "venue", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Symbols: testMarketCatalog(markets, spotIns, perpIns), Markets: markets},
	}
	if got := deps.For(spotIns).Venue(); got != banexg.BanExchange(spot) {
		t.Fatalf("spot instrument reads the %s session", got.Info().MarketType)
	}
	if got := deps.For(perpIns).Venue(); got != banexg.BanExchange(linear) {
		t.Fatalf("perp instrument reads the %s session", got.Info().MarketType)
	}
	if _, market := deps.For(perpIns).Identity(); market != banexg.MarketLinear {
		t.Fatalf("perp identity market = %q", market)
	}
}

func TestRuntimeDepsIsReference(t *testing.T) {
	f := newTwoMarketFixture(t)
	if f.deps.IsReference(f.alphaIns) || f.deps.IsReference(f.betaIns) {
		t.Fatal("an instrument of a market of the runtime is reported as reference data")
	}
	if !f.deps.IsReference(f.outside) {
		t.Fatal("an instrument outside every market is not reported as reference data")
	}
	if f.deps.IsReference(nil) || (*RuntimeDeps)(nil).IsReference(f.outside) {
		t.Fatal("nil instrument / nil dependencies reported reference data")
	}
	// a runtime without markets has no reference instruments
	bare := &RuntimeDeps{
		Env: &rtenv.Env{Symbols: ormCatalog.NewCatalogForVenue("alpha")},
	}
	if bare.IsReference(f.outside) {
		t.Fatal("a runtime without markets reported reference data")
	}
	// a single-market runtime serves its own instruments and still tells the others apart
	one := exgmarket.MarketsOf(f.alpha)
	single := &RuntimeDeps{
		Env: &rtenv.Env{Symbols: testMarketCatalog(one, f.alphaIns, f.betaIns), Markets: one},
	}
	if single.IsReference(f.alphaIns) || !single.IsReference(f.betaIns) {
		t.Fatal("single-market runtime misjudged reference instruments")
	}
	if single.For(f.alphaIns) != single || single.Venue() != banexg.BanExchange(f.alpha) {
		t.Fatal("a single-market runtime must answer unscoped for its only market")
	}
}

// A feeder is bound to the venue of its instrument's market for its whole life, and batch downloads go to the
// venue of each feeder.
func TestFeederReadsTheVenueOfItsMarket(t *testing.T) {
	f := newTwoMarketFixture(t)
	if err := ValidateFeederRuntimeIdentity(f.deps, f.betaIns); err != nil {
		t.Fatalf("feeder of market beta rejected: %v", err)
	}
	if err := ValidateFeederRuntimeIdentity(f.deps, f.alphaIns); err != nil {
		t.Fatalf("feeder of market alpha rejected: %v", err)
	}
	if err := ValidateFeederRuntimeIdentity(f.deps, f.outside); err == nil {
		t.Fatal("a live feeder was accepted for an instrument outside every market")
	}
	// a feeder built with the root dependencies is rebound to its own market
	beta := &SeriesFeeder{Feeder: Feeder{Instrument: f.betaIns}}
	beta.BindSubscriptionIngress(f.deps, f.symbols, nil)
	if beta.Deps == f.deps || beta.Deps.Venue() != banexg.BanExchange(f.beta) || beta.dataVenue() != banexg.BanExchange(f.beta) {
		t.Fatalf("feeder of market beta reads venue %q", exgvenue.VenueID(beta.Deps.Venue()))
	}
	if added := beta.SubTfs([]string{"1m"}, false); len(added) != 1 {
		t.Fatalf("feeder of market beta could not subscribe a timeframe: %v", added)
	}
	alpha := &SeriesFeeder{Feeder: Feeder{Instrument: f.alphaIns, Deps: f.deps}}
	if alpha.dataVenue() != banexg.BanExchange(f.alpha) {
		t.Fatalf("feeder of market alpha reads venue %q", exgvenue.VenueID(alpha.dataVenue()))
	}

	// gap recovery asks the venue of the instrument, never the other one
	if _, rows, err := AutoFetchOhlcv(f.deps, f.betaIns, "1m", 0, 60_000); err != nil || rows != nil {
		t.Fatalf("recovery on a venue without K-lines = %v, %v", rows, err)
	}
	if f.beta.asked != 1 || f.alpha.asked != 0 {
		t.Fatalf("recovery asked alpha %d times and beta %d times, want only beta", f.alpha.asked, f.beta.asked)
	}

	// batch download: each feeder gets its own venue; a venue without K-lines is skipped
	f.beta.fetches = true
	venues, canDown, err := FeederDownloadVenues(f.deps, map[int32]IDataFeeder{f.alphaIns.ID: alpha, f.betaIns.ID: beta})
	if err != nil || !canDown {
		t.Fatalf("download venues: canDown=%v err=%v", canDown, err)
	}
	if venues[f.alphaIns.ID] != nil || venues[f.betaIns.ID] != banexg.BanExchange(f.beta) {
		t.Fatalf("download venues = a:%q b:%q, want a:none b:beta", exgvenue.VenueID(venues[f.alphaIns.ID]), exgvenue.VenueID(venues[f.betaIns.ID]))
	}
	stray := &SeriesFeeder{Feeder: Feeder{Instrument: f.outside, Deps: f.deps}}
	if _, _, err := FeederDownloadVenues(f.deps, map[int32]IDataFeeder{f.outside.ID: stray}); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("a feeder no venue serves returned %v, want bad config", err)
	}
	if _, canDown, err := FeederDownloadVenues(f.deps, map[int32]IDataFeeder{}); err != nil || canDown {
		t.Fatalf("no feeders in a several-market runtime: canDown=%v err=%v", canDown, err)
	}
}
