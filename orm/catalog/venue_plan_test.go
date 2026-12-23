package catalog

import (
	"context"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func TestPlanVenueSync(t *testing.T) {
	btc := ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT")
	eth := ormtest.CryptoPerpMarket("ETH/USDT:USDT", "ETH", "USDT")
	table := banexg.MarketMap{btc.Symbol: btc, eth.Symbol: eth}
	acceptsBTC := func(m *banexg.Market) bool { return m.Symbol == btc.Symbol }
	covers := func(ins *orm.Instrument) bool { return ins.Symbol != "SKIP" }
	marketOK := func(ins *orm.Instrument) bool { return ins.Symbol != "NOMARKET" }
	base := SyncOptions{Markets: table, Covers: covers}

	for _, tc := range []struct {
		name                      string
		live, snapshot            bool
		authority, keepCal        bool
		wantLive, wantSnap        bool
		wantListed                int
		wantKeepFacts, wantKeepCa bool
	}{
		{name: "not live", wantLive: false},
		{name: "snapshot beats live", live: true, snapshot: true, wantSnap: true},
		{name: "live authority", live: true, authority: true, keepCal: true, wantLive: true, wantListed: 1, wantKeepCa: true},
		{name: "live non-authority keeps facts", live: true, wantLive: true, wantListed: 1, wantKeepFacts: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := planVenueSync(base, tc.live, tc.snapshot, acceptsBTC, marketOK, tc.authority, tc.keepCal, 4242)
			if plan.Live != tc.wantLive || plan.Sync.MarketSnapshot != tc.wantSnap || plan.Listed != tc.wantListed {
				t.Fatalf("plan live=%v snapshot=%v listed=%d", plan.Live, plan.Sync.MarketSnapshot, plan.Listed)
			}
			if !plan.Live {
				if len(plan.Sync.Markets) != len(table) {
					t.Fatalf("a non-live plan must leave the table untouched: %d", len(plan.Sync.Markets))
				}
				return
			}
			if len(plan.Sync.Markets) != 1 || plan.Sync.Markets[btc.Symbol] == nil {
				t.Fatalf("scoped markets = %v", plan.Sync.Markets)
			}
			if plan.Sync.KeepFacts != tc.wantKeepFacts || plan.Sync.KeepCalendar != tc.wantKeepCa || plan.Sync.NowMS != 4242 {
				t.Fatalf("sync flags = %+v", plan.Sync)
			}
			// Covers is the venue's own AND the market's
			for _, c := range []struct {
				symbol string
				want   bool
			}{{"BTC/USDT:USDT", true}, {"SKIP", false}, {"NOMARKET", false}} {
				if got := plan.Sync.Covers(&orm.Instrument{Symbol: c.symbol}); got != c.want {
					t.Errorf("Covers(%s) = %v, want %v", c.symbol, got, c.want)
				}
			}
		})
	}
	if len(base.Markets) != len(table) {
		t.Fatal("planning must not modify its input")
	}
}

func TestPlanVenueCompletion(t *testing.T) {
	venue := ormtest.NewMarketVenue("binance", banexg.MarketLinear)
	markets := &exgmarket.Markets{}
	market := markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, venue, venue)
	table := banexg.MarketMap{}
	for _, m := range []*banexg.Market{
		ormtest.CryptoPerpMarket("BTC/USDT:USDT", "BTC", "USDT"), // stored without facts: completed
		ormtest.CryptoPerpMarket("ETH/USDT:USDT", "ETH", "USDT"), // unknown: added
		ormtest.CryptoSpotMarket("BTC/USDT", "BTC", "USDT"),      // another market type: ignored
	} {
		table[m.Symbol] = m
	}
	cat := NewCatalog()
	if err := cat.SetInstruments([]*orm.Instrument{
		ormtest.LegacyRow(1, "BTC/USDT:USDT", orm.KindPerp, 0, 0),   // listed by the table
		ormtest.LegacyRow(2, "FTT/USDT:USDT", orm.KindPerp, 0, 500), // delisted: currencies come from its symbol
	}); err != nil {
		t.Fatal(err)
	}

	plan := cat.planVenueCompletion(context.Background(), market, "binance", venue, table, true)
	if len(plan.adds) != 1 || plan.adds[0].Symbol != "ETH/USDT:USDT" {
		t.Fatalf("adds = %+v", plan.adds)
	}
	if len(plan.fills) != 2 || len(plan.aliases) != 1 {
		t.Fatalf("fills=%d aliases=%d", len(plan.fills), len(plan.aliases))
	}
	btc, ftt := plan.fills[0], plan.fills[1]
	if btc.ID != 1 || btc.Factless() || btc.Quote != "USDT" {
		t.Fatalf("BTC fill = %+v, want the venue's facts on the stored sid", btc)
	}
	if plan.aliases[0].Sid != 1 || plan.aliases[0].Source != "binance" || plan.aliases[0].RawID != "BTC/USDT:USDT" {
		t.Fatalf("alias = %+v", plan.aliases[0])
	}
	if ftt.ID != 2 || ftt.Base != "FTT" || ftt.Quote != "USDT" || ftt.DelistMs != 500 {
		t.Fatalf("FTT fill = %+v", ftt)
	}

	// add=false (a live run: SyncVenue adds) plans the same fills and no additions
	noAdd := cat.planVenueCompletion(context.Background(), market, "binance", venue, table, false)
	if len(noAdd.adds) != 0 || len(noAdd.fills) != 2 {
		t.Fatalf("add=false plan = %+v", noAdd)
	}
	// planning reads the catalog only
	if cat.Get("binance", "ETH/USDT:USDT") != nil {
		t.Fatal("planning must not register instruments")
	}
}
