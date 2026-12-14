package live

import (
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
)

func shanghaiCal(t testing.TB) *calendar.Calendar {
	t.Helper()
	c, err := calendar.NewFromTemplates(calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}},
		TZ:       "Asia/Shanghai", From: 20240101, To: 20241231,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func shMS(t testing.TB, s string) int64 {
	t.Helper()
	loc, _ := time.LoadLocation("Asia/Shanghai")
	v, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v.UnixMilli()
}

// 2024-02-05 (Mon) 08:00 in Shanghai is 2024-02-04 00:00 UTC: the UTC day of "now" is a Sunday for the whole
// morning session's first hours, but the trading day is Monday, and Friday's fills are not "today".
func TestOnCurrentTradingDayRollsAtTheInstrumentsDay(t *testing.T) {
	cn := shanghaiCal(t)
	now := shMS(t, "2024-02-05 10:00")
	if !common.OnCurrentTradingDay(cn, shMS(t, "2024-02-05 09:31"), now) {
		t.Fatal("same trading day")
	}
	if common.OnCurrentTradingDay(cn, shMS(t, "2024-02-02 14:59"), now) {
		t.Fatal("Friday is the previous trading day")
	}
	// at 15:00:00 sharp the day has not rolled yet; a fill at the close belongs to the day
	if !common.OnCurrentTradingDay(cn, shMS(t, "2024-02-05 15:00"), shMS(t, "2024-02-05 15:00")) {
		t.Fatal("closing instant is part of the day")
	}
	// on the weekend "today" is the last trading day: Friday's close still counts, Thursday's does not
	sat := shMS(t, "2024-02-03 11:00")
	if !common.OnCurrentTradingDay(cn, shMS(t, "2024-02-02 14:00"), sat) || common.OnCurrentTradingDay(cn, shMS(t, "2024-02-01 14:00"), sat) {
		t.Fatal("weekend shows the last trading day")
	}
	// 24x7: the UTC day. 2024-02-05 00:30 Shanghai is still 2024-02-04 in UTC.
	if !common.OnCurrentTradingDay(calendar.FullDay, shMS(t, "2024-02-04 20:00"), shMS(t, "2024-02-05 07:00")) {
		t.Fatal("crypto day is the UTC day")
	}
	if common.OnCurrentTradingDay(calendar.FullDay, shMS(t, "2024-02-04 20:00"), shMS(t, "2024-02-05 09:00")) {
		t.Fatal("crypto day rolls at 00:00 UTC (08:00 Shanghai)")
	}
}

func TestDayPnLBaseCurrencyAndUnavailable(t *testing.T) {
	mk := func(profit float64, cur string) *ormo.InOutOrder {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Profit: profit}}
		od.SetLedger(&ormo.OrderLedger{Currency: cur})
		return od
	}
	conv := &ormo.BaseConv{Base: "USD", Rate: func(from, to string, _ int64) (float64, bool) {
		if from == "CNY" {
			return 0.1, true
		}
		return 0, false
	}}
	at := func(*ormo.InOutOrder) int64 { return 1 }
	sum, miss := common.DayPnL([]*ormo.InOutOrder{mk(5, "USD"), mk(100, "CNY")}, conv, at)
	if sum != 15 || len(miss) != 0 {
		t.Fatalf("sum %v miss %v", sum, miss)
	}
	sum, miss = common.DayPnL([]*ormo.InOutOrder{mk(5, "USD"), mk(7, "HKD"), mk(8, "HKD")}, conv, at)
	if sum != 5 || !slices.Equal(miss, []string{"HKD"}) {
		t.Fatalf("unavailable must be flagged, not 0: sum %v miss %v", sum, miss)
	}
}
