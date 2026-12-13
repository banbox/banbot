package ormtest

import (
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
)

const RollTZ = "Asia/Shanghai"

// rollDays returns the local midnights (the 1d bar ts) of n consecutive weekdays from Monday 2024-03-04.
func RollDays(t testing.TB, n int) []int64 {
	t.Helper()
	loc, err := time.LoadLocation(RollTZ)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]int64, 0, n)
	for d := time.Date(2024, 3, 4, 0, 0, 0, 0, loc); len(out) < n; d = d.AddDate(0, 0, 1) {
		if wd := d.Weekday(); wd != time.Saturday && wd != time.Sunday {
			out = append(out, d.UnixMilli())
		}
	}
	return out
}

func RollIns(id int32, symbol string, expiry string) *orm.Instrument {
	ins := &orm.Instrument{ID: id, Scope: "XR", Asset: "future", Kind: orm.KindFuture, Symbol: symbol, Product: "rb", Base: "rb", Quote: "CNY"}
	if expiry != "" {
		loc, _ := time.LoadLocation(RollTZ)
		at, err := time.ParseInLocation("2006-01-02 15:04", expiry+" 15:00", loc)
		if err != nil {
			panic(err)
		}
		ins.Expiry = at.UnixMilli()
	}
	return ins
}

// rollBars builds bars on days[from:from+len(vals)], vals = {close, volume, oi}.
func RollBars(days []int64, from int, vals ...[3]float64) []orm.RollBar {
	out := make([]orm.RollBar, 0, len(vals))
	for i, v := range vals {
		out = append(out, orm.RollBar{DayMS: days[from+i], Close: v[0], Volume: v[1], OI: v[2]})
	}
	return out
}

// rollConst repeats {close, volume, oi} n times.
func RollConst(n int, close, vol, oi float64) [][3]float64 {
	out := make([][3]float64, n)
	for i := range out {
		out[i] = [3]float64{close, vol, oi}
	}
	return out
}

func RollCal(t testing.TB) *calendar.Calendar {
	return TestAShareCalendar(t, 20240101, 20241231)
}

// rollOpen is the effect time of a roll on a day-only calendar: the day's 1d bar label, which precedes the first
// session (see rollCalendar.startOf).
func RollOpen(t testing.TB, day int64) int64 {
	return day
}
