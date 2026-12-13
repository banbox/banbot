package series

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

// The daily limits of a trading day land on every bar of that day, for intraday and for daily bars; a value the
// venue does not give stays absent. The venue keys days by the market's local midnight.
func TestEnrichBarsStockLimitsOnEveryBarOfTradingDay(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := &orm.Instrument{ID: 7, Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600519.SH", Quote: "CNY"}
	venue := &ormtest.EnrichLimitVenue{Limits: []*banexg.PriceLimit{
		{Symbol: ins.Symbol, Time: at("2024-06-05 00:00"), Upper: 99, Lower: 98, PrevClose: 97},
		{Symbol: ins.Symbol, Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10},
		{Symbol: ins.Symbol, Time: at("2024-06-07 00:00"), Upper: 12},
	}}
	thu := map[string]float64{orm.FieldLimitUp: 11, orm.FieldLimitDown: 9, orm.FieldPreClose: 10}
	fri := map[string]float64{orm.FieldLimitUp: 12}

	minute := []*orm.DataSeries{
		ormtest.EnrichRow(ins, "1m", at("2024-06-06 09:30")),
		ormtest.EnrichRow(ins, "1m", at("2024-06-06 13:00")),
		ormtest.EnrichRow(ins, "1m", at("2024-06-06 14:59")),
		ormtest.EnrichRow(ins, "1m", at("2024-06-07 09:30")),
		ormtest.EnrichRow(ins, "1m", at("2024-06-10 09:30")), // the venue has no record for this day
	}
	enricher := NewBarEnricher(venue, ins, "1m", cal)
	if enricher == nil {
		t.Fatal("a stock instrument on a venue with price limits must be enriched")
	}
	if err := enricher.Enrich(minute); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, minute[0], "thu open", thu)
	ormtest.EnrichWant(t, minute[1], "thu afternoon", thu)
	ormtest.EnrichWant(t, minute[2], "thu close", thu)
	ormtest.EnrichWant(t, minute[3], "fri open", fri)
	ormtest.EnrichWant(t, minute[4], "mon open", nil)
	// One request serves the batch; the venue has nothing for the last day, which costs one follow-up probe.
	sent := len(venue.Calls)
	if sent < 1 || sent > 2 || venue.Calls[0].Symbol != ins.Symbol {
		t.Fatalf("the batch must be served by one request and at most one probe, got %+v", venue.Calls)
	}
	// The same days again: served from the enricher's records.
	again := []*orm.DataSeries{ormtest.EnrichRow(ins, "1m", at("2024-06-07 10:00"))}
	if err := enricher.Enrich(again); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, again[0], "fri again", fri)
	if len(venue.Calls) != sent {
		t.Fatalf("days already requested must not be requested again, got %d requests", len(venue.Calls)-sent)
	}

	venue.Calls = nil
	daily := []*orm.DataSeries{
		ormtest.EnrichRow(ins, "1d", at("2024-06-06 00:00")),
		ormtest.EnrichRow(ins, "1d", at("2024-06-07 00:00")),
	}
	if err := EnrichBars(venue, ins, "1d", daily, cal); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, daily[0], "thu daily", thu)
	ormtest.EnrichWant(t, daily[1], "fri daily", fri)
	if len(venue.Calls) != 1 {
		t.Fatalf("daily bars: want 1 request, got %d", len(venue.Calls))
	}
}

// SetRange makes the batches of one download share a single request.
func TestEnrichBarsOneRequestPerDownloadRange(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := &orm.Instrument{ID: 7, Scope: "XSHG", Asset: banexg.AssetETF, Kind: orm.KindSpot, Symbol: "510300.SH", Quote: "CNY"}
	venue := &ormtest.EnrichLimitVenue{Limits: []*banexg.PriceLimit{
		{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9},
		{Time: at("2024-06-07 00:00"), Upper: 12, Lower: 10},
		{Time: at("2024-06-11 00:00"), Upper: 13, Lower: 11},
	}}
	enricher := NewBarEnricher(venue, ins, "1m", cal)
	enricher.SetRange(at("2024-06-06 09:30"), at("2024-06-11 15:00"))
	// Batches arrive newest first, as a reverse download delivers them.
	for _, batch := range [][2]string{{"2024-06-11 09:30", "13"}, {"2024-06-07 09:30", "12"}, {"2024-06-06 09:30", "11"}} {
		rows := []*orm.DataSeries{ormtest.EnrichRow(ins, "1m", at(batch[0]))}
		if err := enricher.Enrich(rows); err != nil {
			t.Fatal(err)
		}
		if got := rows[0].Values[orm.FieldLimitUp]; got == nil {
			t.Fatalf("batch %s: limit_up missing", batch[0])
		}
	}
	if len(venue.Calls) != 1 {
		t.Fatalf("want one request for the declared range, got %d: %+v", len(venue.Calls), venue.Calls)
	}
}

// Settlement price and open interest are end-of-day facts: only the daily bar of the trading day carries them.
// The previous trading day's settlement is known all day and lands on every bar, including the night session
// that opens the next trading day. The venue keys days by the UTC midnight of the date and pages its answers.
func TestEnrichBarsFutureSettlementWithoutLookAhead(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := ormtest.EnrichFutureCalendar(t)
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	ins := &orm.Instrument{ID: 9, Scope: "XSGE", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "rb2410", Quote: "CNY"}
	venue := &ormtest.EnrichSettleVenue{Page: 1, Settles: []*banexg.Settlement{
		{Symbol: ins.Symbol, Time: ormtest.EnrichUTCDate(t, "2024-06-06"), Price: 3500, OpenInterest: 100},
		{Symbol: ins.Symbol, Time: ormtest.EnrichUTCDate(t, "2024-06-07"), Price: 3550, OpenInterest: 120},
	}}
	minute := []*orm.DataSeries{
		ormtest.EnrichRow(ins, "1m", at("2024-06-06 09:00")), // Thursday: Wednesday's settlement is not published
		ormtest.EnrichRow(ins, "1m", at("2024-06-06 21:00")), // Thursday night = Friday's trading day
		ormtest.EnrichRow(ins, "1m", at("2024-06-07 09:00")),
		ormtest.EnrichRow(ins, "1m", at("2024-06-07 14:59")),
		ormtest.EnrichRow(ins, "1m", at("2024-06-07 21:00")), // Friday night = Monday's trading day
	}
	if err := EnrichBars(venue, ins, "1m", minute, cal); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, minute[0], "thu day", nil)
	ormtest.EnrichWant(t, minute[1], "thu night", map[string]float64{orm.FieldPreSettle: 3500})
	ormtest.EnrichWant(t, minute[2], "fri open", map[string]float64{orm.FieldPreSettle: 3500})
	ormtest.EnrichWant(t, minute[3], "fri close", map[string]float64{orm.FieldPreSettle: 3500})
	ormtest.EnrichWant(t, minute[4], "fri night", map[string]float64{orm.FieldPreSettle: 3550})
	// One record per page: the venue is followed until the span is covered, never once per bar.
	if n := len(venue.Calls); n < 2 || n > 3 {
		t.Fatalf("paged venue: want 2-3 requests, got %d: %+v", n, venue.Calls)
	}

	venue.Page, venue.Calls = 0, nil
	daily := []*orm.DataSeries{
		ormtest.EnrichRow(ins, "1d", at("2024-06-06 00:00")),
		ormtest.EnrichRow(ins, "1d", at("2024-06-07 00:00")),
		ormtest.EnrichRow(ins, "1d", at("2024-06-10 00:00")),
	}
	if err := EnrichBars(venue, ins, "1d", daily, cal); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, daily[0], "thu daily", map[string]float64{orm.FieldSettle: 3500, orm.FieldOpenInterest: 100})
	ormtest.EnrichWant(t, daily[1], "fri daily", map[string]float64{orm.FieldSettle: 3550, orm.FieldOpenInterest: 120, orm.FieldPreSettle: 3500})
	ormtest.EnrichWant(t, daily[2], "mon daily", map[string]float64{orm.FieldPreSettle: 3550})
	// Monday's settlement is not published yet: one request plus one probe for the missing tail.
	if n := len(venue.Calls); n < 1 || n > 2 {
		t.Fatalf("daily bars: want 1-2 requests, got %d", n)
	}
}

// A venue without the capability a family's columns need leaves them absent and is never asked.
func TestEnrichBarsMissingCapabilityLeavesColumnsAbsent(t *testing.T) {
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	at := ormtest.TestCalMS(t, "Asia/Shanghai", "2024-06-06 09:30")
	stock := &orm.Instrument{ID: 7, Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600519.SH"}
	future := &orm.Instrument{ID: 9, Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "rb2410"}

	if NewBarEnricher(&ormtest.EnrichPlainVenue{}, stock, "1m", cal) != nil {
		t.Fatal("a venue without capabilities must not be enriched from")
	}
	rows := []*orm.DataSeries{ormtest.EnrichRow(stock, "1m", at)}
	if err := EnrichBars(&ormtest.EnrichPlainVenue{}, stock, "1m", rows, cal); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, rows[0], "plain venue", nil)
	if len(rows[0].Values) != 5 {
		t.Fatalf("values changed: %v", rows[0].Values)
	}

	// The capability of another family's columns does not count.
	limits := &ormtest.EnrichLimitVenue{Limits: []*banexg.PriceLimit{{Time: at, Upper: 2, Lower: 1}}}
	rows = []*orm.DataSeries{ormtest.EnrichRow(future, "1m", at)}
	if err := EnrichBars(limits, future, "1m", rows, cal); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, rows[0], "future on a limits-only venue", nil)
	settles := &ormtest.EnrichSettleVenue{Settles: []*banexg.Settlement{{Time: at, Price: 5}}}
	rows = []*orm.DataSeries{ormtest.EnrichRow(stock, "1m", at)}
	if err := EnrichBars(settles, stock, "1m", rows, cal); err != nil {
		t.Fatal(err)
	}
	ormtest.EnrichWant(t, rows[0], "stock on a settlements-only venue", nil)
	if len(limits.Calls)+len(settles.Calls) != 0 {
		t.Fatalf("capabilities no column needs were requested: %d + %d", len(limits.Calls), len(settles.Calls))
	}
}

// Families without fed columns are a strict no-op: no request, no allocation.
func TestEnrichBarsNoOpForFamiliesWithoutFedColumns(t *testing.T) {
	venue := &ormtest.EnrichFullVenue{}
	for _, ins := range []*orm.Instrument{
		{ID: 1, Scope: "binance", Asset: banexg.AssetCrypto, Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT"},
		{ID: 2, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT"},
		{ID: 3, Scope: "fxv", Asset: banexg.AssetForex, Kind: orm.KindSpot, Symbol: "EUR/USD"},
		nil,
	} {
		if ins.BarFamily().NeedsEnrich() {
			t.Fatalf("family %s has no fed columns", ins.BarFamily().Name)
		}
		var rows []*orm.DataSeries
		if ins != nil {
			rows = []*orm.DataSeries{ormtest.EnrichRow(ins, "1m", 1717632000000)}
		}
		allocs := testing.AllocsPerRun(100, func() {
			enricher := NewBarEnricher(venue, ins, "1m", nil)
			enricher.SetRange(1717632000000, 1717718400000)
			if err := enricher.Enrich(rows); err != nil {
				t.Fatal(err)
			}
			if err := EnrichBars(venue, ins, "1m", rows, nil); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("family %s: enrichment allocated %v times", ins.BarFamily().Name, allocs)
		}
		if ins != nil && len(rows[0].Values) != 5 {
			t.Fatalf("values changed: %v", rows[0].Values)
		}
	}
	if venue.Requests != 0 {
		t.Fatalf("a family without fed columns sent %d requests", venue.Requests)
	}
}
