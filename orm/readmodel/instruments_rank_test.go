package readmodel

import (
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
)

func TestRankInstruments(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	ins := func(id int32, symbol, base, quote, kind, status string) *orm.Instrument {
		return &orm.Instrument{ID: id, Symbol: symbol, Base: base, Quote: quote, Kind: kind, Status: status}
	}
	expired := ins(12, "BTC/USDT:USDT-200101", "BTC", "USDT", "future", "")
	expired.Expiry = 1_000
	dated := ins(3, "BTC/USDT:USDT-991231", "BTC", "USDT", "future", "")
	dated.Expiry = 4_000_000_000_000
	rows := []*orm.Instrument{
		ins(1, "WBTC/USDT", "WBTC", "USDT", "spot", ""),
		ins(2, "BTCDOWN/USDT", "BTCDOWN", "USDT", "spot", "suspended"),
		dated,
		ins(4, "PUMPBTC/USDT", "PUMPBTC", "USDT", "spot", ""),
		ins(5, "BTCDOM/USDT:USDT", "BTCDOM", "USDT", "perp", ""),
		ins(6, "BTC/USDC", "BTC", "USDC", "spot", ""),
		ins(7, "BTC/USDT", "BTC", "USDT", "spot", ""),
		ins(8, "BTC/USDT:USDT", "BTC", "USDT", "perp", ""),
		ins(9, "BTC/USDP", "BTC", "USDP", "spot", "suspended"),
		ins(10, "ETH/BTC", "ETH", "BTC", "spot", ""),
		ins(11, "LUNC/USDT", "LUNC", "USDT", "spot", ""),
		expired,
	}
	order := func(keyword string, matches []*orm.Instrument) []int32 {
		got := slices.Clone(matches)
		rankInstruments(got, rows, keyword, nil, nil, now)
		ids := make([]int32, len(got))
		for i, g := range got {
			ids[i] = g.ID
		}
		return ids
	}
	want := []int32{7, 8, 6, 3, 9, 12, 5, 2, 1, 4, 10}
	matches := slices.DeleteFunc(slices.Clone(rows), func(i *orm.Instrument) bool { return i.Base == "LUNC" })
	if got := order("btc", matches); !slices.Equal(got, want) {
		t.Fatalf("ranked %v, want %v", got, want)
	}
	reversed := slices.Clone(matches)
	slices.Reverse(reversed)
	if got := order("btc", reversed); !slices.Equal(got, want) {
		t.Fatalf("order depends on the input: %v", got)
	}
	if got := order("btc/usdt", []*orm.Instrument{dated, rows[7], rows[6]}); !slices.Equal(got, []int32{7, 8, 3}) {
		t.Fatalf("pair search: %v", got)
	}
	// without a keyword the widely listed base leads, and nothing suspended precedes a tradable row
	if got := order("", []*orm.Instrument{rows[1], rows[10], rows[6]}); !slices.Equal(got, []int32{7, 11, 2}) {
		t.Fatalf("default order: %v", got)
	}
}

// A pair typed without separators finds it, and the perpetual of the main pair is not pushed out by the same spot
// pair listed on several venues.
func TestSearchKeywordAndVenueRepeats(t *testing.T) {
	ins := func(id int32, scope, symbol, kind string) *orm.Instrument {
		return &orm.Instrument{ID: id, Scope: scope, Symbol: symbol, Base: "BTC", Quote: "USDT", Kind: kind}
	}
	var rows []*orm.Instrument
	for i, scope := range []string{"a", "b", "c", "d", "e"} {
		rows = append(rows, ins(int32(i+1), scope, "BTC/USDT", "spot"), ins(int32(i+11), scope, "BTC/USDT:USDT", "linear"))
	}
	for _, typed := range []string{"btcusdt", "BTC-USDT", "btc/usdt", " Btc:Usdt "} {
		if !matchInstrument(rows[0], InstrumentQuery{}, searchKey(typed), nil, nil, nil, nil) {
			t.Errorf("%q finds nothing", typed)
		}
	}
	for _, typed := range []string{"btc", "btcusdt"} {
		got := slices.Clone(rows)
		rankInstruments(got, rows, searchKey(typed), nil, nil, time.UnixMilli(1))
		if got[0].Kind != "spot" || got[1].Kind != "linear" || got[0].Scope != got[1].Scope {
			t.Errorf("%q: top two %s %s %s %s", typed, got[0].Scope, got[0].Symbol, got[1].Scope, got[1].Symbol)
		}
	}
	if searchKey("/") != "/" {
		t.Error("a keyword of separators only must not match everything")
	}
}

func TestRankCursor(t *testing.T) {
	if n, err := parseRankCursor("r1.20"); err != nil || n != 20 {
		t.Fatal(n, err)
	}
	for _, bad := range []string{"v1.20", "r1.-1", "20", "r1.x"} {
		if _, err := parseRankCursor(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}
