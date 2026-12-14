package catalog

import (
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func masterFixture(t *testing.T) (*Catalog, *ormtest.MarketVenue) {
	t.Helper()
	feed := ormtest.NewMarketVenue("feed", banexg.MarketSpot)
	c := NewCatalogWithAllocator(nil)
	full := &orm.Instrument{ID: 1, Symbol: "AAA", Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot,
		Base: "AAA", Quote: "CNY", Settle: "CNY", Tick: 0.01, Lot: 100, Multiplier: 1, CalendarID: "XSHG", TZ: "Asia/Shanghai"}
	bare := &orm.Instrument{ID: 2, Symbol: "BBB", Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot}
	for _, ins := range []*orm.Instrument{full, bare} {
		if err := c.CacheChecked(ins); err != nil {
			t.Fatal(err)
		}
		c.CacheAlias(&orm.SymbolAlias{Sid: ins.ID, Source: "feed", RawID: ins.Symbol + ".SH"})
	}
	return c, feed
}

func TestMarketsFromMasterSkipsFactlessAndReportsThem(t *testing.T) {
	c, _ := masterFixture(t)
	markets, gaps := MarketsFromMaster(c, &banexg.ExgInfo{ID: "feed", MarketType: banexg.MarketSpot})
	m := markets["AAA.SH"]
	if len(markets) != 1 || m == nil || m.Quote != "CNY" || !m.Spot || m.Precision.Price != 0.01 ||
		m.Precision.ModePrice != banexg.PrecModeTickSize || m.Stock == nil || m.Stock.LotSize != 100 || m.ExgReal != "XSHG" || m.TimeZone != "Asia/Shanghai" {
		t.Fatalf("markets = %#v", markets)
	}
	if len(gaps) != 1 || gaps[0].Sid != 2 || strings.Join(gaps[0].Missing, ",") != "quote,settle,tick,calendar_id,tz" {
		t.Fatalf("gaps = %+v", gaps)
	}
}

func TestResolveStoredMasterTypedErrors(t *testing.T) {
	c, _ := masterFixture(t)
	got, err := ResolveStoredMaster(c, "feed", []string{"AAA.SH"})
	if err != nil || len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("resolve = %v %v", got, err)
	}
	_, err = ResolveStoredMaster(c, "feed", []string{"AAA.SH", "BBB.SH"})
	if err == nil || err.Code != core.ErrFactsMissing || !strings.Contains(err.Short(), "sid=2 XSHG:BBB missing [quote,settle,tick,calendar_id,tz]") ||
		!strings.Contains(err.Short(), "venues.feed.market_snapshot") {
		t.Fatalf("factless error = %v", err)
	}
	if _, err = ResolveStoredMaster(c, "feed", []string{"NOPE.SH"}); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("unknown symbol error = %v", err)
	}
	var many []MasterFactGap
	for i := range maxListedGaps + 3 {
		many = append(many, MasterFactGap{Sid: int32(i + 1), Key: "k", Missing: []string{"tick"}})
	}
	if msg := MasterFactsError("feed", many).Short(); !strings.Contains(msg, "... and 3 more") {
		t.Fatalf("long list not bounded: %s", msg)
	}
	var target *errs.Error
	if !errors.As(error(err), &target) {
		t.Fatal("typed error expected")
	}
}

// offlineVenue is a venue with no market table that cannot fetch one without the network.
type offlineVenue struct{ *ormtest.MarketVenue }

func (offlineVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeNetFail, "net disabled")
}

func (offlineVenue) GetCurMarkets() banexg.MarketMap { return nil }

func TestUsesStoredMasterConditions(t *testing.T) {
	c, loaded := masterFixture(t)
	feed := offlineVenue{loaded}
	backtest := func(net bool) *core.State {
		return core.NewStateWith(core.WithMode(core.ModeBacktest), core.WithNetDisable(net))
	}
	cfgWith := &config.Config{Venues: map[string]map[string]any{"feed": {"market_snapshot": "@m.json"}}}
	cases := []struct {
		name  string
		state *Catalog
		load  MarketLoad
		want  bool
	}{
		{"offline back-test, no snapshot", c, MarketLoad{Core: backtest(true)}, true},
		{"online back-test keeps the venue table", c, MarketLoad{Core: backtest(false)}, false},
		{"a configured snapshot wins", c, MarketLoad{Config: cfgWith, Core: backtest(true)}, false},
		{"live is never on the master", c, MarketLoad{Core: core.NewStateWith(core.WithMode(core.ModeLive), core.WithNetDisable(true))}, false},
		{"a venue that loads a table offline keeps it", c, MarketLoad{Core: backtest(true)}, false},
		{"no catalog", nil, MarketLoad{Core: backtest(true)}, false},
	}
	for _, tc := range cases {
		venue := banexg.Venue(feed)
		if strings.Contains(tc.name, "loads a table") {
			venue = loaded
			tc.state = NewCatalogWithAllocator(nil) // the decision is kept per catalog
		}
		if got := UsesStoredMaster(tc.state, venue, tc.load); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}
