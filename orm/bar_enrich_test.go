package orm

import (
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// enrichPlainVenue is a venue without any reference-data capability.
type enrichPlainVenue struct {
	banexg.BanExchange
}

type enrichCall struct {
	symbol string
	since  int64
	until  int64
}

// enrichLimitVenue serves daily price limits.
type enrichLimitVenue struct {
	banexg.BanExchange
	limits []*banexg.PriceLimit
	calls  []enrichCall
}

func (v *enrichLimitVenue) FetchPriceLimits(symbol string, since int64, _ int, params map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	until, _ := params[banexg.ParamUntil].(int64)
	v.calls = append(v.calls, enrichCall{symbol: symbol, since: since, until: until})
	var out []*banexg.PriceLimit
	for _, item := range v.limits {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
		}
	}
	return out, nil
}

// enrichSettleVenue serves daily settlements, at most page records per request (0: all).
type enrichSettleVenue struct {
	banexg.BanExchange
	settles []*banexg.Settlement
	page    int
	calls   []enrichCall
}

func (v *enrichSettleVenue) FetchSettlements(symbol string, since int64, _ int, params map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	until, _ := params[banexg.ParamUntil].(int64)
	v.calls = append(v.calls, enrichCall{symbol: symbol, since: since, until: until})
	var out []*banexg.Settlement
	for _, item := range v.settles {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
			if v.page > 0 && len(out) == v.page {
				break
			}
		}
	}
	return out, nil
}

// enrichFullVenue has both capabilities and counts every request.
type enrichFullVenue struct {
	banexg.BanExchange
	requests int
}

func (v *enrichFullVenue) FetchPriceLimits(string, int64, int, map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	v.requests++
	return nil, nil
}

func (v *enrichFullVenue) FetchSettlements(string, int64, int, map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	v.requests++
	return nil, nil
}

func enrichUTCDate(t testing.TB, date string) int64 {
	t.Helper()
	at, err := time.ParseInLocation("2006-01-02", date, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

func enrichRow(ins *Instrument, tf string, timeMS int64) *DataSeries {
	return &DataSeries{Source: SeriesSourceKline, Sid: ins.ID, Ins: ins, TimeFrame: tf, TimeMS: timeMS, Closed: true,
		Values: map[string]any{"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0}}
}

func enrichWant(t *testing.T, row *DataSeries, name string, want map[string]float64) {
	t.Helper()
	for _, field := range []string{FieldPreClose, FieldLimitUp, FieldLimitDown, FieldSettle, FieldPreSettle, FieldOpenInterest} {
		got, has := row.Values[field]
		exp, expected := want[field]
		if !expected {
			if has {
				t.Fatalf("%s: %s must stay absent, got %v", name, field, got)
			}
			continue
		}
		if val, ok := got.(float64); !ok || val != exp {
			t.Fatalf("%s: %s = %v, want %v", name, field, got, exp)
		}
	}
}

func enrichFutureCalendar(t testing.TB) *calendar.Calendar {
	return testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: calendar.KindRegular, Start: 9 * 60, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60},
		},
	}, true)
}

// The daily limits of a trading day land on every bar of that day, for intraday and for daily bars; a value the
// venue does not give stays absent. The venue keys days by the market's local midnight.
func TestEnrichBarsStockLimitsOnEveryBarOfTradingDay(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := &Instrument{ID: 7, Scope: "XSHG", Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "600519.SH", Quote: "CNY"}
	venue := &enrichLimitVenue{limits: []*banexg.PriceLimit{
		{Symbol: ins.Symbol, Time: at("2024-06-05 00:00"), Upper: 99, Lower: 98, PrevClose: 97},
		{Symbol: ins.Symbol, Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10},
		{Symbol: ins.Symbol, Time: at("2024-06-07 00:00"), Upper: 12},
	}}
	thu := map[string]float64{FieldLimitUp: 11, FieldLimitDown: 9, FieldPreClose: 10}
	fri := map[string]float64{FieldLimitUp: 12}

	minute := []*DataSeries{
		enrichRow(ins, "1m", at("2024-06-06 09:30")),
		enrichRow(ins, "1m", at("2024-06-06 13:00")),
		enrichRow(ins, "1m", at("2024-06-06 14:59")),
		enrichRow(ins, "1m", at("2024-06-07 09:30")),
		enrichRow(ins, "1m", at("2024-06-10 09:30")), // the venue has no record for this day
	}
	enricher := NewBarEnricher(venue, ins, "1m", cal)
	if enricher == nil {
		t.Fatal("a stock instrument on a venue with price limits must be enriched")
	}
	if err := enricher.Enrich(minute); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, minute[0], "thu open", thu)
	enrichWant(t, minute[1], "thu afternoon", thu)
	enrichWant(t, minute[2], "thu close", thu)
	enrichWant(t, minute[3], "fri open", fri)
	enrichWant(t, minute[4], "mon open", nil)
	// One request serves the batch; the venue has nothing for the last day, which costs one follow-up probe.
	sent := len(venue.calls)
	if sent < 1 || sent > 2 || venue.calls[0].symbol != ins.Symbol {
		t.Fatalf("the batch must be served by one request and at most one probe, got %+v", venue.calls)
	}
	// The same days again: served from the enricher's records.
	again := []*DataSeries{enrichRow(ins, "1m", at("2024-06-07 10:00"))}
	if err := enricher.Enrich(again); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, again[0], "fri again", fri)
	if len(venue.calls) != sent {
		t.Fatalf("days already requested must not be requested again, got %d requests", len(venue.calls)-sent)
	}

	venue.calls = nil
	daily := []*DataSeries{
		enrichRow(ins, "1d", at("2024-06-06 00:00")),
		enrichRow(ins, "1d", at("2024-06-07 00:00")),
	}
	if err := EnrichBars(venue, ins, "1d", daily, cal); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, daily[0], "thu daily", thu)
	enrichWant(t, daily[1], "fri daily", fri)
	if len(venue.calls) != 1 {
		t.Fatalf("daily bars: want 1 request, got %d", len(venue.calls))
	}
}

// SetRange makes the batches of one download share a single request.
func TestEnrichBarsOneRequestPerDownloadRange(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := &Instrument{ID: 7, Scope: "XSHG", Asset: banexg.AssetETF, Kind: KindSpot, Symbol: "510300.SH", Quote: "CNY"}
	venue := &enrichLimitVenue{limits: []*banexg.PriceLimit{
		{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9},
		{Time: at("2024-06-07 00:00"), Upper: 12, Lower: 10},
		{Time: at("2024-06-11 00:00"), Upper: 13, Lower: 11},
	}}
	enricher := NewBarEnricher(venue, ins, "1m", cal)
	enricher.SetRange(at("2024-06-06 09:30"), at("2024-06-11 15:00"))
	// Batches arrive newest first, as a reverse download delivers them.
	for _, batch := range [][2]string{{"2024-06-11 09:30", "13"}, {"2024-06-07 09:30", "12"}, {"2024-06-06 09:30", "11"}} {
		rows := []*DataSeries{enrichRow(ins, "1m", at(batch[0]))}
		if err := enricher.Enrich(rows); err != nil {
			t.Fatal(err)
		}
		if got := rows[0].Values[FieldLimitUp]; got == nil {
			t.Fatalf("batch %s: limit_up missing", batch[0])
		}
	}
	if len(venue.calls) != 1 {
		t.Fatalf("want one request for the declared range, got %d: %+v", len(venue.calls), venue.calls)
	}
}

// Settlement price and open interest are end-of-day facts: only the daily bar of the trading day carries them.
// The previous trading day's settlement is known all day and lands on every bar, including the night session
// that opens the next trading day. The venue keys days by the UTC midnight of the date and pages its answers.
func TestEnrichBarsFutureSettlementWithoutLookAhead(t *testing.T) {
	const tz = "Asia/Shanghai"
	cal := enrichFutureCalendar(t)
	at := func(text string) int64 { return testCalMS(t, tz, text) }
	ins := &Instrument{ID: 9, Scope: "XSGE", Asset: banexg.AssetFuture, Kind: KindFuture, Symbol: "rb2410", Quote: "CNY"}
	venue := &enrichSettleVenue{page: 1, settles: []*banexg.Settlement{
		{Symbol: ins.Symbol, Time: enrichUTCDate(t, "2024-06-06"), Price: 3500, OpenInterest: 100},
		{Symbol: ins.Symbol, Time: enrichUTCDate(t, "2024-06-07"), Price: 3550, OpenInterest: 120},
	}}
	minute := []*DataSeries{
		enrichRow(ins, "1m", at("2024-06-06 09:00")), // Thursday: Wednesday's settlement is not published
		enrichRow(ins, "1m", at("2024-06-06 21:00")), // Thursday night = Friday's trading day
		enrichRow(ins, "1m", at("2024-06-07 09:00")),
		enrichRow(ins, "1m", at("2024-06-07 14:59")),
		enrichRow(ins, "1m", at("2024-06-07 21:00")), // Friday night = Monday's trading day
	}
	if err := EnrichBars(venue, ins, "1m", minute, cal); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, minute[0], "thu day", nil)
	enrichWant(t, minute[1], "thu night", map[string]float64{FieldPreSettle: 3500})
	enrichWant(t, minute[2], "fri open", map[string]float64{FieldPreSettle: 3500})
	enrichWant(t, minute[3], "fri close", map[string]float64{FieldPreSettle: 3500})
	enrichWant(t, minute[4], "fri night", map[string]float64{FieldPreSettle: 3550})
	// One record per page: the venue is followed until the span is covered, never once per bar.
	if n := len(venue.calls); n < 2 || n > 3 {
		t.Fatalf("paged venue: want 2-3 requests, got %d: %+v", n, venue.calls)
	}

	venue.page, venue.calls = 0, nil
	daily := []*DataSeries{
		enrichRow(ins, "1d", at("2024-06-06 00:00")),
		enrichRow(ins, "1d", at("2024-06-07 00:00")),
		enrichRow(ins, "1d", at("2024-06-10 00:00")),
	}
	if err := EnrichBars(venue, ins, "1d", daily, cal); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, daily[0], "thu daily", map[string]float64{FieldSettle: 3500, FieldOpenInterest: 100})
	enrichWant(t, daily[1], "fri daily", map[string]float64{FieldSettle: 3550, FieldOpenInterest: 120, FieldPreSettle: 3500})
	enrichWant(t, daily[2], "mon daily", map[string]float64{FieldPreSettle: 3550})
	// Monday's settlement is not published yet: one request plus one probe for the missing tail.
	if n := len(venue.calls); n < 1 || n > 2 {
		t.Fatalf("daily bars: want 1-2 requests, got %d", n)
	}
}

// A venue without the capability a family's columns need leaves them absent and is never asked.
func TestEnrichBarsMissingCapabilityLeavesColumnsAbsent(t *testing.T) {
	cal := testAShareCalendar(t, 20240101, 20241231)
	at := testCalMS(t, "Asia/Shanghai", "2024-06-06 09:30")
	stock := &Instrument{ID: 7, Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "600519.SH"}
	future := &Instrument{ID: 9, Asset: banexg.AssetFuture, Kind: KindFuture, Symbol: "rb2410"}

	if NewBarEnricher(&enrichPlainVenue{}, stock, "1m", cal) != nil {
		t.Fatal("a venue without capabilities must not be enriched from")
	}
	rows := []*DataSeries{enrichRow(stock, "1m", at)}
	if err := EnrichBars(&enrichPlainVenue{}, stock, "1m", rows, cal); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, rows[0], "plain venue", nil)
	if len(rows[0].Values) != 5 {
		t.Fatalf("values changed: %v", rows[0].Values)
	}

	// The capability of another family's columns does not count.
	limits := &enrichLimitVenue{limits: []*banexg.PriceLimit{{Time: at, Upper: 2, Lower: 1}}}
	rows = []*DataSeries{enrichRow(future, "1m", at)}
	if err := EnrichBars(limits, future, "1m", rows, cal); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, rows[0], "future on a limits-only venue", nil)
	settles := &enrichSettleVenue{settles: []*banexg.Settlement{{Time: at, Price: 5}}}
	rows = []*DataSeries{enrichRow(stock, "1m", at)}
	if err := EnrichBars(settles, stock, "1m", rows, cal); err != nil {
		t.Fatal(err)
	}
	enrichWant(t, rows[0], "stock on a settlements-only venue", nil)
	if len(limits.calls)+len(settles.calls) != 0 {
		t.Fatalf("capabilities no column needs were requested: %d + %d", len(limits.calls), len(settles.calls))
	}
}

// Families without fed columns are a strict no-op: no request, no allocation.
func TestEnrichBarsNoOpForFamiliesWithoutFedColumns(t *testing.T) {
	venue := &enrichFullVenue{}
	for _, ins := range []*Instrument{
		{ID: 1, Scope: "binance", Asset: banexg.AssetCrypto, Kind: KindPerp, Symbol: "BTC/USDT:USDT"},
		{ID: 2, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT"},
		{ID: 3, Scope: "fxv", Asset: banexg.AssetForex, Kind: KindSpot, Symbol: "EUR/USD"},
		nil,
	} {
		if ins.BarFamily().NeedsEnrich() {
			t.Fatalf("family %s has no fed columns", ins.BarFamily().Name)
		}
		var rows []*DataSeries
		if ins != nil {
			rows = []*DataSeries{enrichRow(ins, "1m", 1717632000000)}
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
	if venue.requests != 0 {
		t.Fatalf("a family without fed columns sent %d requests", venue.requests)
	}
}

// The family data decides which capability a column needs, and which values wait for the end of the day.
func TestBarFamilyFeedData(t *testing.T) {
	for _, fam := range BarFamilies() {
		for _, field := range fam.Fields {
			if field.Feed != "" && field.Kline != "" {
				t.Fatalf("%s.%s is fed twice", fam.Name, field.Name)
			}
			if field.DayEnd && field.Feed == "" {
				t.Fatalf("%s.%s: DayEnd needs a feed", fam.Name, field.Name)
			}
		}
		if got := len(fam.limits) + len(fam.settle); fam.NeedsEnrich() != (got > 0) {
			t.Fatalf("%s: NeedsEnrich disagrees with its fed columns", fam.Name)
		}
	}
	stock, future := BarFamilyByName(BarFamilyStock), BarFamilyByName(BarFamilyFuture)
	if len(stock.limits) != 3 || len(stock.settle) != 0 || len(future.limits) != 0 || len(future.settle) != 3 {
		t.Fatalf("fed columns: stock %d/%d future %d/%d", len(stock.limits), len(stock.settle), len(future.limits), len(future.settle))
	}
}

// Without a catalog market the download names no market type: the venue's default applies.
func TestDownloadMarketTypeWithoutBoundMarket(t *testing.T) {
	ins := &Instrument{ID: 1, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT"}
	var none *Queries
	if got := none.downloadMarketType(ins); got != "" {
		t.Fatalf("nil query: %q", got)
	}
	if got := (&Queries{symbols: NewCatalogForVenue("binance")}).downloadMarketType(ins); got != "" {
		t.Fatalf("catalog without markets: %q", got)
	}
}
