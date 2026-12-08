package orm

import (
	"testing"

	"github.com/banbox/banexg"
)

func TestListingEditsMarksMissingAndClearsRelisted(t *testing.T) {
	const now = int64(1789232880000)
	rows := map[int32]*ExSymbol{
		1: {ID: 1, Exchange: "bybit", Market: "linear", Symbol: "BTC/USDT:USDT", ListMs: 10},
		2: {ID: 2, Exchange: "bybit", Market: "linear", Symbol: "GONE/USDT:USDT", ListMs: 20},
		3: {ID: 3, Exchange: "bybit", Market: "linear", Symbol: "ICP/USDT:USDT", ListMs: 30, DelistMs: 500},
		4: {ID: 4, Exchange: "bybit", Market: "linear", Symbol: "OLD/USDT:USDT", ListMs: 40, DelistMs: 600},
		5: {ID: 5, Exchange: "bybit", Market: "linear", Symbol: "HALT/USDT:USDT", ListMs: 50, DelistMs: 700},
		6: {ID: 6, Exchange: "bybit", Market: "linear", Symbol: "BTC/USDT:USDT-270326", ListMs: 60, DelistMs: 800},
		7: {ID: 7, Exchange: "bybit", Market: "spot", Symbol: "XMR/USDT", ListMs: 70, DelistMs: 900},
		8: {ID: 8, Exchange: "binance", Market: "linear", Symbol: "ICP/USDT:USDT", ListMs: 80, DelistMs: 950},
	}
	markets := banexg.MarketMap{
		"BTC/USDT:USDT":        {Active: true},
		"ICP/USDT:USDT":        {Active: true},
		"HALT/USDT:USDT":       {Active: false},
		"BTC/USDT:USDT-270326": {Active: true, Expiry: 800},
		"XMR/USDT":             {Active: true},
	}
	edits := listingEdits(rows, "bybit", "linear", markets, now)
	got := make(map[int32]*ExSymbol, len(edits))
	for _, item := range edits {
		got[item.ID] = item
	}
	if len(got) != 2 {
		t.Fatalf("edited sids %v, want only the missing and the re-listed symbol", got)
	}
	if item := got[2]; item == nil || item.DelistMs != now || item.ListMs != 20 {
		t.Fatalf("symbol missing from the market table was not marked delisted: %+v", item)
	}
	if item := got[3]; item == nil || item.DelistMs != 0 || item.ListMs != 30 {
		t.Fatalf("symbol tradable again kept its delist time: %+v", item)
	}
	if rows[2].DelistMs != 0 || rows[3].DelistMs != 500 {
		t.Fatal("catalog rows were mutated before the database write")
	}
}
