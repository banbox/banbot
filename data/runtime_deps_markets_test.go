package data

import (
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"strings"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	utils2 "github.com/banbox/banexg/utils"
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
func testMarketCatalog(markets *exg.Markets, instruments ...*orm.Instrument) *orm.Catalog {
	symbols := orm.NewCatalog()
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
	markets                    *exg.Markets
	symbols                    *orm.Catalog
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
	f.markets = exg.MarketsOf(f.alpha, f.beta)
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
	if got := deps.For(f.alphaIns).exchange(); got != banexg.BanExchange(f.alpha) {
		t.Fatalf("venue of the alpha instrument = %v, want alpha", exg.VenueID(got))
	}
	if got := deps.For(f.betaIns).exchange(); got != banexg.BanExchange(f.beta) {
		t.Fatalf("venue of the beta instrument = %v, want beta", exg.VenueID(got))
	}
	if got := deps.ForSymbol(f.betaIns.Symbol).exchange(); got != banexg.BanExchange(f.beta) {
		t.Fatalf("venue of the beta symbol = %v, want beta", exg.VenueID(got))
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
	if exchange := deps.exchange(); exchange != nil {
		t.Fatalf("unscoped venue = %v, want none", exg.VenueID(exchange))
	}
	name, market, err := deps.ResolveIdentity()
	if err == nil || name != "" || market != "" {
		t.Fatalf("unscoped identity = %q/%q (%v), want the several-markets error", name, market, err)
	}
	if !strings.Contains(err.Error(), "alpha_spot") || !strings.Contains(err.Error(), "beta_linear") ||
		!strings.Contains(err.Error(), "per instrument") {
		t.Fatalf("unscoped identity error = %v, want it to name the markets and the per-instrument rule", err)
	}
	if name, market := deps.identity(); name != "" || market != "" {
		t.Fatalf("unscoped hot-path identity = %q/%q, want empty", name, market)
	}
	// an instrument outside every market is served by no venue
	if got := deps.For(f.outside); got != deps || got.exchange() != nil {
		t.Fatalf("an instrument outside the markets got venue %v", exg.VenueID(got.exchange()))
	}
}

func TestRuntimeDepsForKeepsMarketTypesOfOneVenueApart(t *testing.T) {
	spot, linear := testVenue("venue", banexg.MarketSpot), testVenue("venue", banexg.MarketLinear)
	markets := exg.MarketsOf(spot, linear)
	spotIns := &orm.Instrument{ID: 1, Scope: "venue", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	perpIns := &orm.Instrument{ID: 2, Scope: "venue", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Symbols: testMarketCatalog(markets, spotIns, perpIns), Markets: markets},
	}
	if got := deps.For(spotIns).exchange(); got != banexg.BanExchange(spot) {
		t.Fatalf("spot instrument reads the %s session", got.Info().MarketType)
	}
	if got := deps.For(perpIns).exchange(); got != banexg.BanExchange(linear) {
		t.Fatalf("perp instrument reads the %s session", got.Info().MarketType)
	}
	if _, market := deps.For(perpIns).identity(); market != banexg.MarketLinear {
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
		Env: &rtenv.Env{Symbols: orm.NewCatalogForVenue("alpha")},
	}
	if bare.IsReference(f.outside) {
		t.Fatal("a runtime without markets reported reference data")
	}
	// a single-market runtime serves its own instruments and still tells the others apart
	one := exg.MarketsOf(f.alpha)
	single := &RuntimeDeps{
		Env: &rtenv.Env{Symbols: testMarketCatalog(one, f.alphaIns, f.betaIns), Markets: one},
	}
	if single.IsReference(f.alphaIns) || !single.IsReference(f.betaIns) {
		t.Fatal("single-market runtime misjudged reference instruments")
	}
	if single.For(f.alphaIns) != single || single.exchange() != banexg.BanExchange(f.alpha) {
		t.Fatal("a single-market runtime must answer unscoped for its only market")
	}
}

// A feeder is bound to the venue of its instrument's market for its whole life, and batch downloads go to the
// venue of each feeder.
func TestFeederReadsTheVenueOfItsMarket(t *testing.T) {
	f := newTwoMarketFixture(t)
	if err := validateFeederRuntimeIdentity(f.deps, f.betaIns); err != nil {
		t.Fatalf("feeder of market beta rejected: %v", err)
	}
	if err := validateFeederRuntimeIdentity(f.deps, f.alphaIns); err != nil {
		t.Fatalf("feeder of market alpha rejected: %v", err)
	}
	if err := validateFeederRuntimeIdentity(f.deps, f.outside); err == nil {
		t.Fatal("a live feeder was accepted for an instrument outside every market")
	}
	// a feeder built with the root dependencies is rebound to its own market
	beta := &SeriesFeeder{Feeder: Feeder{Instrument: f.betaIns}}
	beta.bindSubscriptionIngress(f.deps, f.symbols, nil)
	if beta.deps == f.deps || beta.deps.exchange() != banexg.BanExchange(f.beta) || beta.dataVenue() != banexg.BanExchange(f.beta) {
		t.Fatalf("feeder of market beta reads venue %q", exg.VenueID(beta.deps.exchange()))
	}
	if added := beta.SubTfs([]string{"1m"}, false); len(added) != 1 {
		t.Fatalf("feeder of market beta could not subscribe a timeframe: %v", added)
	}
	alpha := &SeriesFeeder{Feeder: Feeder{Instrument: f.alphaIns, deps: f.deps}}
	if alpha.dataVenue() != banexg.BanExchange(f.alpha) {
		t.Fatalf("feeder of market alpha reads venue %q", exg.VenueID(alpha.dataVenue()))
	}

	// gap recovery asks the venue of the instrument, never the other one
	if _, rows, err := autoFetchOhlcvWithRuntimeDeps(f.deps, f.betaIns, "1m", 0, 60_000); err != nil || rows != nil {
		t.Fatalf("recovery on a venue without K-lines = %v, %v", rows, err)
	}
	if f.beta.asked != 1 || f.alpha.asked != 0 {
		t.Fatalf("recovery asked alpha %d times and beta %d times, want only beta", f.alpha.asked, f.beta.asked)
	}

	// batch download: each feeder gets its own venue; a venue without K-lines is skipped
	f.beta.fetches = true
	venues, canDown, err := feederDownloadVenues(f.deps, map[int32]IDataFeeder{f.alphaIns.ID: alpha, f.betaIns.ID: beta})
	if err != nil || !canDown {
		t.Fatalf("download venues: canDown=%v err=%v", canDown, err)
	}
	if venues[f.alphaIns.ID] != nil || venues[f.betaIns.ID] != banexg.BanExchange(f.beta) {
		t.Fatalf("download venues = a:%q b:%q, want a:none b:beta", exg.VenueID(venues[f.alphaIns.ID]), exg.VenueID(venues[f.betaIns.ID]))
	}
	stray := &SeriesFeeder{Feeder: Feeder{Instrument: f.outside, deps: f.deps}}
	if _, _, err := feederDownloadVenues(f.deps, map[int32]IDataFeeder{f.outside.ID: stray}); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("a feeder no venue serves returned %v, want bad config", err)
	}
	if _, canDown, err := feederDownloadVenues(f.deps, map[int32]IDataFeeder{}); err != nil || canDown {
		t.Fatalf("no feeders in a several-market runtime: canDown=%v err=%v", canDown, err)
	}
}

// One watcher serves two markets: every pair is subscribed and admitted with the identity of its own market.
func TestSeriesWatcherIdentityIsPerMarket(t *testing.T) {
	f := newTwoMarketFixture(t)
	w := &SeriesWatcher{deps: f.deps, symbols: f.symbols, jobs: make(map[string]map[int32]*PairTFCache)}
	for pair, want := range map[int32][2]string{
		f.alphaIns.ID: {"alpha", banexg.MarketSpot},
		f.betaIns.ID:  {"beta", banexg.MarketLinear},
		f.outside.ID:  {"", ""},
		9999:          {"", ""}, // a sid no catalog knows
	} {
		if name, market := w.pairIdentity(pair); name != want[0] || market != want[1] {
			t.Errorf("identity of sid %d = %q/%q, want %q/%q", pair, name, market, want[0], want[1])
		}
	}
	// a job of another identity than the one the caller names is rejected before anything is saved
	err := w.WatchJobs("alpha", banexg.MarketSpot, "ohlcv", WatchJob{Ins: f.alphaIns, Symbol: f.alphaIns.Symbol, TimeFrame: "1m"},
		WatchJob{Ins: f.betaIns, Symbol: f.betaIns.Symbol, TimeFrame: "1m"})
	if err == nil || err.Code != core.ErrBadConfig || len(w.jobs) != 0 || len(w.initMsgs) != 0 {
		t.Fatalf("watching a beta pair on alpha = %v (jobs %v), want a bad-config identity mismatch and nothing saved", err, w.jobs)
	}
	err = w.WatchJobs("", "", "ohlcv", WatchJob{Ins: f.outside, Symbol: f.outside.Symbol, TimeFrame: "1m"})
	if err == nil || err.Code != core.ErrInvalidSymbol || len(w.jobs) != 0 || len(w.initMsgs) != 0 {
		t.Fatalf("watching a pair no market serves = %v, want invalid symbol and nothing saved", err)
	}

	// admission of spider messages
	w.setJob("ohlcv", f.alphaIns.ID, &PairTFCache{TimeFrame: "1m", TFSecs: 60, exSymbol: f.alphaIns})
	w.setJob("ohlcv", f.betaIns.ID, &PairTFCache{TimeFrame: "1m", TFSecs: 60, exSymbol: f.betaIns})
	w.setPairIdentity(f.alphaIns.ID, "alpha", banexg.MarketSpot)
	w.setPairIdentity(f.betaIns.ID, "beta", banexg.MarketLinear)
	var got []string
	w.OnDataMsg = func(msg *SeriesMsg) { got = append(got, fmt.Sprintf("%d", msg.Sid)) }
	push := func(key string, ins *orm.Instrument) {
		raw, err := utils2.Marshal(NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{{
			Source: orm.SeriesSourceKline, Sid: ins.ID, TimeMS: 60_000, EndMS: 120_000, TimeFrame: "1m", Closed: true,
			Values: map[string]any{"close": 1.0},
		}}})
		if err != nil {
			t.Fatal(err)
		}
		w.onSpiderSeries(&utils.IOMsgRaw{Action: key, Data: raw})
	}
	push("uohlcv_alpha_spot_"+f.alphaIns.Symbol, f.alphaIns) // not watched as uohlcv: ignored
	w.setJob(core.WsSubKLine, f.alphaIns.ID, &PairTFCache{TimeFrame: "1m", TFSecs: 60, exSymbol: f.alphaIns})
	w.setJob(core.WsSubKLine, f.betaIns.ID, &PairTFCache{TimeFrame: "1m", TFSecs: 60, exSymbol: f.betaIns})
	push(core.WsSubKLine+"_alpha_spot_"+f.alphaIns.Symbol, f.alphaIns)
	push(core.WsSubKLine+"_beta_linear_"+f.betaIns.Symbol, f.betaIns)
	push(core.WsSubKLine+"_alpha_spot_"+f.betaIns.Symbol, f.betaIns)    // beta's pair under alpha's identity
	push(core.WsSubKLine+"_beta_linear_"+f.alphaIns.Symbol, f.alphaIns) // alpha's pair under beta's identity
	push(core.WsSubKLine+"_gamma_spot_"+f.alphaIns.Symbol, f.alphaIns)  // a venue the runtime does not watch
	want := []string{fmt.Sprint(f.alphaIns.ID), fmt.Sprint(f.betaIns.ID)}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("admitted messages = %v, want %v", got, want)
	}
	if !w.watchesIdentity("alpha", banexg.MarketSpot) || !w.watchesIdentity("beta", banexg.MarketLinear) ||
		w.watchesIdentity("gamma", banexg.MarketSpot) || w.watchesIdentity("alpha", banexg.MarketLinear) {
		t.Fatal("price identities do not match the watched markets")
	}
}
