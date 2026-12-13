package ormo

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/refdata"
)

func testAShare(t testing.TB) *calendar.Calendar {
	t.Helper()
	c, err := calendar.NewFromTemplates(calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}},
		TZ:       "Asia/Shanghai", From: 20240101, To: 20241231,
		Holidays: []int32{20240209, 20240212, 20240213, 20240214, 20240215, 20240216},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func shAt(t testing.TB, s string) int64 {
	t.Helper()
	loc, _ := time.LoadLocation("Asia/Shanghai")
	v, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v.UnixMilli()
}

func dayOrder(enterMS, exitMS int64, enter, exit, qty float64, cur string) *InOutOrder {
	od := &InOutOrder{
		IOrder: &IOrder{Symbol: "600000", Status: InOutStatusFullExit, EnterAt: enterMS, ExitAt: exitMS},
		Enter:  &ExOrder{UpdateAt: enterMS, Filled: qty, Average: enter, Amount: qty},
		Exit:   &ExOrder{UpdateAt: exitMS, Filled: qty, Average: exit, Amount: qty},
	}
	od.Profit = (exit - enter) * qty
	if cur != "" {
		od.SetLedger(&OrderLedger{Currency: cur})
	}
	return od
}

func TestBaseConvConvert(t *testing.T) {
	rates := refdata.NewFXRates(context.Background(), refdata.FXOptions{Base: "USD"})
	rates.Put("USD", "CNY", 1, 7)
	conv := &BaseConv{Base: "CNY", Rate: rates.Rate}
	if v, ok := conv.Convert(10, "CNY", 5); !ok || v != 10 {
		t.Fatalf("base: %v %v", v, ok)
	}
	if v, ok := conv.Convert(10, "", 5); !ok || v != 10 {
		t.Fatalf("empty: %v %v", v, ok)
	}
	if v, ok := conv.Convert(7, "USD", 5); !ok || math.Abs(v-49) > 1e-9 {
		t.Fatalf("usd: %v %v", v, ok)
	}
	if v, ok := conv.Convert(7, "HKD", 5); ok || v != 0 {
		t.Fatalf("missing rate must be unavailable, not converted: %v %v", v, ok)
	}
	var none *BaseConv
	if _, ok := none.Convert(1, "USD", 1); ok {
		t.Fatal("nil converter cannot convert a foreign currency")
	}
}

func TestDayGridTradingDays(t *testing.T) {
	cn := testAShare(t)
	// Fri 2024-02-02 .. Tue 2024-02-20: weekends and the spring festival are not units
	g := NewDayGrid(shAt(t, "2024-02-02 10:00"), shAt(t, "2024-02-20 10:00"), cn)
	want := []int32{20240202, 20240205, 20240206, 20240207, 20240208, 20240219, 20240220}
	if !slices.Equal(g.Dates, want) {
		t.Fatalf("dates %v", g.Dates)
	}
	// crypto: every UTC date
	g = NewDayGrid(1706745600000, 1706745600000+3*86400000, calendar.FullDay)
	if len(g.Dates) != 4 || g.Dates[0] != 20240201 {
		t.Fatalf("24x7 dates %v", g.Dates)
	}
	// a 24x7 member of a mixed portfolio keeps every date
	g = NewDayGrid(shAt(t, "2024-02-02 10:00"), shAt(t, "2024-02-06 10:00"), cn, calendar.FullDay)
	if len(g.Dates) != 5 {
		t.Fatalf("mixed dates %v", g.Dates)
	}
}

func TestCalcDayReturnsAShareDayRoll(t *testing.T) {
	cn := testAShare(t)
	grid := NewDayGrid(shAt(t, "2024-02-02 09:30"), shAt(t, "2024-02-06 15:00"), cn)
	if len(grid.Dates) != 3 { // Fri, Mon, Tue
		t.Fatalf("grid %v", grid.Dates)
	}
	// entered Friday 14:00 (after lunch), exited Tuesday 10:00; closes per trading day
	od := dayOrder(shAt(t, "2024-02-02 14:00"), shAt(t, "2024-02-06 10:00"), 10, 13, 100, "")
	closes := []float64{11, 12, 13}
	r := CalcDayReturns([]*InOutOrder{od}, closes, grid, cn, nil)
	want := []float64{100, 100, 100} // (11-10)*100, (12-11)*100, (13-12)*100
	if !slices.Equal(r.Returns, want) || r.Off != 0 || r.End != 3 || len(r.FXMissing) != 0 {
		t.Fatalf("returns %+v", r)
	}
	// Exit at the 15:00 close belongs to that trading day; the unit of Friday is not rolled by a lunch break
	od = dayOrder(shAt(t, "2024-02-02 09:31"), shAt(t, "2024-02-02 15:00"), 10, 12, 10, "")
	r = CalcDayReturns([]*InOutOrder{od}, closes, grid, cn, nil)
	if r.Returns[0] != 20 || r.Returns[1] != 0 || r.End != 1 {
		t.Fatalf("same-day order %+v", r)
	}
	// exit 1 ms after the close sits in no session: it is accounted to the next trading day open
	od = dayOrder(shAt(t, "2024-02-02 09:31"), shAt(t, "2024-02-02 15:00")+1, 10, 12, 10, "")
	r = CalcDayReturns([]*InOutOrder{od}, closes, grid, cn, nil)
	if r.End != 2 {
		t.Fatalf("exit after the close must roll to the next trading day: %+v", r)
	}
}

func TestCalcDayReturnsBaseCurrency(t *testing.T) {
	cn := testAShare(t)
	grid := NewDayGrid(shAt(t, "2024-02-05 09:30"), shAt(t, "2024-02-06 15:00"), cn)
	rates := refdata.NewFXRates(context.Background(), refdata.FXOptions{Base: "USD"})
	rates.Put("USD", "CNY", 1, 7)
	conv := &BaseConv{Base: "USD", Rate: rates.Rate}
	// a CNY order: 10 -> 12 x 7 = 14 CNY, valued at 1/7 USD per CNY
	cnyOd := dayOrder(shAt(t, "2024-02-05 10:00"), shAt(t, "2024-02-05 14:00"), 10, 12, 7, "CNY")
	usdOd := dayOrder(shAt(t, "2024-02-05 10:00"), shAt(t, "2024-02-05 14:00"), 10, 12, 7, "USD")
	r := CalcDayReturns([]*InOutOrder{cnyOd, usdOd}, nil, grid, cn, conv)
	if len(r.FXMissing) != 0 || math.Abs(r.Returns[0]-(14.0/7+14)) > 1e-9 {
		t.Fatalf("converted %+v", r)
	}
	// HKD has no rate: the order is excluded and flagged, never counted as 0 silently
	hkdOd := dayOrder(shAt(t, "2024-02-05 10:00"), shAt(t, "2024-02-05 14:00"), 10, 12, 7, "HKD")
	r = CalcDayReturns([]*InOutOrder{hkdOd, usdOd}, nil, grid, cn, conv)
	if !slices.Equal(r.FXMissing, []string{"HKD"}) || r.Returns[0] != 14 {
		t.Fatalf("unavailable %+v", r)
	}
}

func TestCalcUnitReturnsConvMatchesPlain(t *testing.T) {
	const day = int64(86400000)
	start := int64(1706745600000)
	od := dayOrder(start+3600000, start+2*day+3600000, 10, 12, 5, "USDT")
	od.Enter.FeeQuote, od.Exit.FeeQuote = 0.1, 0.2
	closes := []float64{10.5, 11, 11.5, 12}
	plain, off, end := CalcUnitReturns([]*InOutOrder{od}, closes, start, start+4*day, day)
	got := CalcUnitReturnsConv([]*InOutOrder{od}, closes, start, start+4*day, day, &BaseConv{Base: "USDT"})
	if !slices.Equal(plain, got.Returns) || off != got.Off || end != got.End {
		t.Fatalf("base-currency conv must equal CalcUnitReturns: %v vs %+v", plain, got)
	}
	rates := refdata.NewFXRates(context.Background(), refdata.FXOptions{Base: "USDT"})
	rates.Put("USDT", "EUR", 1, 0.5)
	// 1 EUR = 2 USDT
	od.SetLedger(&OrderLedger{Currency: "EUR"})
	got = CalcUnitReturnsConv([]*InOutOrder{od}, closes, start, start+4*day, day, &BaseConv{Base: "USDT", Rate: rates.Rate})
	if len(got.FXMissing) != 0 || math.Abs(got.Returns[0]-plain[0]*2) > 1e-9 {
		t.Fatalf("eur %+v vs %v", got, plain)
	}
	got = CalcUnitReturnsConv([]*InOutOrder{od}, closes, start, start+4*day, day, &BaseConv{Base: "USDT"})
	if !slices.Equal(got.FXMissing, []string{"EUR"}) || got.Returns[0] != 0 {
		t.Fatalf("unavailable %+v", got)
	}
}

func TestSummarizeTradesInBaseCurrency(t *testing.T) {
	rates := refdata.NewFXRates(context.Background(), refdata.FXOptions{Base: "USD"})
	rates.Put("USD", "CNY", 1, 10)
	conv := &BaseConv{Base: "USD", Rate: rates.Rate}
	a, b := closedSummaryOrder(1000, 2000, -10), closedSummaryOrder(1000, 3000, -1)
	a.ledger = &OrderLedger{Currency: "CNY"}
	b.ledger = &OrderLedger{Currency: "USD"}
	got := SummarizeTradesIn([]*InOutOrder{a, b}, conv)
	if len(got.Drawdowns) != 1 || math.Abs(got.Drawdowns[0].Depth-2) > 1e-9 {
		t.Fatalf("converted drawdown %+v", got)
	}
	b.ledger = &OrderLedger{Currency: "HKD"}
	got = SummarizeTradesIn([]*InOutOrder{a, b}, conv)
	if got.Drawdowns != nil || !slices.Equal(got.FXUnavailable, []string{"HKD"}) {
		t.Fatalf("unavailable %+v", got)
	}
}

func TestTradingDateBetweenDays(t *testing.T) {
	cn := testAShare(t)
	sat := shAt(t, "2024-02-03 10:00")
	if got := TradingDate(cn, sat, false); got != 20240205 {
		t.Fatalf("saturday forward = %d", got)
	}
	if got := TradingDate(cn, sat, true); got != 20240202 {
		t.Fatalf("saturday backward = %d", got)
	}
	// the close of Friday belongs to Friday, in both directions
	if got := TradingDate(cn, shAt(t, "2024-02-02 15:00"), false); got != 20240202 {
		t.Fatalf("closing instant = %d", got)
	}
	// crypto: the UTC date, even for a timestamp that is the next day in Shanghai
	if got := TradingDate(nil, shAt(t, "2024-02-03 07:00"), false); got != 20240202 {
		t.Fatalf("24x7 = %d", got)
	}
}

func TestCalcDayReturnsMixedPortfolioGrid(t *testing.T) {
	cn := testAShare(t)
	// the union with a 24x7 market keeps the weekend as grid dates: the A-share order is flat there
	grid := NewDayGrid(shAt(t, "2024-02-02 09:30"), shAt(t, "2024-02-05 15:00"), cn, calendar.FullDay)
	if len(grid.Dates) != 4 { // Fri, Sat, Sun, Mon
		t.Fatalf("grid %v", grid.Dates)
	}
	od := dayOrder(shAt(t, "2024-02-02 10:00"), shAt(t, "2024-02-05 10:00"), 10, 12, 10, "")
	closes := []float64{11, 11, 11, 12} // the weekend carries Friday's close
	r := CalcDayReturns([]*InOutOrder{od}, closes, grid, cn, nil)
	want := []float64{10, 0, 0, 10}
	if !slices.Equal(r.Returns, want) {
		t.Fatalf("returns %v want %v", r.Returns, want)
	}
}
