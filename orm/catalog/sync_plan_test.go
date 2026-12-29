package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func TestPlanVenueFactsKeepCalendar(t *testing.T) {
	cur := &orm.Instrument{ID: 5, Ver: 9, Scope: "x", Symbol: "A", CalendarID: "cal", TZ: "Asia/Tokyo"}
	want := &orm.Instrument{Scope: "x", Symbol: "A", CalendarID: "other", TZ: "UTC", Tick: 0.5}

	merged, changed := planVenueFacts(cur, want, SyncOptions{KeepCalendar: true}, nil)
	if !changed || merged.Tick != 0.5 {
		t.Fatalf("a new fact must produce a new version: changed=%v merged=%+v", changed, merged)
	}
	if merged.CalendarID != "cal" || merged.TZ != "Asia/Tokyo" {
		t.Fatalf("KeepCalendar lost the master's calendar: %+v", merged)
	}
	if merged.ID != 5 || merged.Ver != 9 {
		t.Fatalf("identity must survive the merge: %+v", merged)
	}

	merged, _ = planVenueFacts(cur, want, SyncOptions{}, nil)
	if merged.CalendarID != "other" {
		t.Fatalf("without KeepCalendar the venue calendar wins: %+v", merged)
	}

	same := cur.Clone()
	if _, changed := planVenueFacts(cur, same, SyncOptions{}, nil); changed {
		t.Fatal("equal facts must not produce a new version")
	}
}

func TestPlanVenueWantsSortsAndCollectsScopes(t *testing.T) {
	info := &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketSpot}
	markets := banexg.MarketMap{
		"ETH/USDT": {Symbol: "ETH/USDT", Type: banexg.MarketSpot, Base: "ETH", Quote: "USDT", Spot: true, Active: true},
		"BTC/USDT": {Symbol: "BTC/USDT", Type: banexg.MarketSpot, Base: "BTC", Quote: "USDT", Spot: true, Active: true},
	}
	wants, scopes, err := planVenueWants(info, markets)
	if err != nil {
		t.Fatal(err)
	}
	if len(wants) != 2 || wants[0].Symbol != "BTC/USDT" || wants[1].Symbol != "ETH/USDT" {
		t.Fatalf("wants are not in symbol order: %+v", wants)
	}
	if len(scopes) != 1 || scopes[0] != "binance" {
		t.Fatalf("scopes = %v, want [binance]", scopes)
	}
}
