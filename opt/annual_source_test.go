package opt

import (
	"testing"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// annualSourceFixture is a catalog with a crypto instrument (24x7), a US stock with a stored calendar, a stock
// that names a calendar nobody stored, and a stock that names none.
func annualSourceFixture(t *testing.T) (*ReportDeps, map[string]*ormo.InOutOrder) {
	t.Helper()
	cat := ormCatalog.NewCatalogWithAllocator(nil)
	cat.Calendars().Set("XNYS", reportUS(t))
	ins := []*orm.Instrument{
		{ID: 1, Symbol: "BTC/USDT", Scope: "binance", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Quote: "USDT"},
		{ID: 2, Symbol: "AAPL", Scope: "XNAS", Asset: banexg.AssetStock, Kind: orm.KindSpot, Quote: "USD", CalendarID: "XNYS", TZ: "America/New_York"},
		{ID: 3, Symbol: "LOST", Scope: "XNAS", Asset: banexg.AssetStock, Kind: orm.KindSpot, Quote: "USD", CalendarID: "NOPE", TZ: "America/New_York"},
		{ID: 4, Symbol: "BARE", Scope: "XNAS", Asset: banexg.AssetStock, Kind: orm.KindSpot, Quote: "USD"},
	}
	ods := map[string]*ormo.InOutOrder{}
	for _, in := range ins {
		if err := cat.CacheChecked(in); err != nil {
			t.Fatal(err)
		}
		ods[in.Symbol] = &ormo.InOutOrder{IOrder: &ormo.IOrder{Sid: int64(in.ID), Symbol: in.Symbol}}
	}
	return &ReportDeps{Symbols: cat}, ods
}

func TestAnnualDaysSource(t *testing.T) {
	deps, ods := annualSourceFixture(t)
	end := int64(1735603200000) // 2024-12-31
	run := func(bars int, syms ...string) *BTResult {
		r := &BTResult{BarNum: bars, EndMS: end}
		var orders []*ormo.InOutOrder
		for _, s := range syms {
			orders = append(orders, ods[s])
		}
		r.obsCals = deps.orderCalendars(orders)
		r.setAnnualDays(deps, orders)
		return r
	}
	cases := []struct {
		name   string
		bars   int
		syms   []string
		source string
		days   float64
	}{
		{"no bars", 0, nil, AnnualSourceNoBars, 365},
		{"bars but no order", 10, nil, AnnualSourceNoOrders, 365},
		{"crypto is 24x7 by definition", 10, []string{"BTC/USDT"}, AnnualSourceCalendar, 365},
		{"stock with its stored calendar", 10, []string{"AAPL"}, AnnualSourceCalendar, 252},
		{"named calendar that is not stored", 10, []string{"LOST"}, AnnualSourceUnresolved, 365},
		{"stock that names no calendar", 10, []string{"BARE"}, AnnualSourceUnresolved, 365},
		{"one unresolved member marks the union", 10, []string{"AAPL", "BARE"}, AnnualSourceUnresolved, 365},
	}
	for _, tc := range cases {
		got := run(tc.bars, tc.syms...)
		if got.AnnualDaysSource != tc.source || got.AnnualDays != tc.days {
			t.Errorf("%s: source %q days %v, want %q %v", tc.name, got.AnnualDaysSource, got.AnnualDays, tc.source, tc.days)
		}
	}
	// the warning is once per unresolved calendar
	r := run(10, "LOST", "BARE")
	if len(r.warnedCalendars) != 2 || !r.warnedCalendars["NOPE"] || !r.warnedCalendars["XNAS:BARE (no calendar id)"] {
		t.Fatalf("warned = %v", r.warnedCalendars)
	}
}
