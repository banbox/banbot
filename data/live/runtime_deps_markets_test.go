package live

import (
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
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
	deps                       *data.RuntimeDeps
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
	f.deps = (&data.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Symbols: f.symbols, Markets: f.markets},
	}).EnableScopes()
	return f
}

// One watcher serves two markets: every pair is subscribed and admitted with the identity of its own market.
func TestSeriesWatcherIdentityIsPerMarket(t *testing.T) {
	f := newTwoMarketFixture(t)
	w := &SeriesWatcher{Deps: f.deps, Symbols: f.symbols, jobs: make(map[string]map[int32]*WatchJob)}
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
	w.setJob("ohlcv", f.alphaIns.ID, &WatchJob{TimeFrame: "1m", Ins: f.alphaIns})
	w.setJob("ohlcv", f.betaIns.ID, &WatchJob{TimeFrame: "1m", Ins: f.betaIns})
	w.setPairIdentity(f.alphaIns.ID, "alpha", banexg.MarketSpot)
	w.setPairIdentity(f.betaIns.ID, "beta", banexg.MarketLinear)
	var got []string
	w.OnDataMsg = func(msg *spider.SeriesMsg) { got = append(got, fmt.Sprintf("%d", msg.Sid)) }
	push := func(venue, market string, symbolOf, ins *orm.Instrument) {
		w.onSpiderSeries(seriesFrame(t, spider.KindUOHLCV, venue, market, symbolOf.Symbol, ins.ID, 60, 60, []*orm.DataSeries{{
			Source: orm.SeriesSourceKline, Sid: ins.ID, TimeMS: 60_000, EndMS: 120_000, TimeFrame: "1m", Closed: true,
			Values: map[string]any{"close": 1.0},
		}}))
	}
	push("alpha", "spot", f.alphaIns, f.alphaIns) // not watched as uohlcv: ignored
	w.setJob(core.WsSubKLine, f.alphaIns.ID, &WatchJob{TimeFrame: "1m", Ins: f.alphaIns})
	w.setJob(core.WsSubKLine, f.betaIns.ID, &WatchJob{TimeFrame: "1m", Ins: f.betaIns})
	push("alpha", "spot", f.alphaIns, f.alphaIns)
	push("beta", "linear", f.betaIns, f.betaIns)
	push("alpha", "spot", f.betaIns, f.betaIns)    // beta's pair under alpha's identity
	push("beta", "linear", f.alphaIns, f.alphaIns) // alpha's pair under beta's identity
	push("gamma", "spot", f.alphaIns, f.alphaIns)  // a venue the runtime does not watch
	want := []string{fmt.Sprint(f.alphaIns.ID), fmt.Sprint(f.betaIns.ID)}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("admitted messages = %v, want %v", got, want)
	}
	if !w.watchesIdentity("alpha", banexg.MarketSpot) || !w.watchesIdentity("beta", banexg.MarketLinear) ||
		w.watchesIdentity("gamma", banexg.MarketSpot) || w.watchesIdentity("alpha", banexg.MarketLinear) {
		t.Fatal("price identities do not match the watched markets")
	}
}
