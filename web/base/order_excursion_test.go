package base

import (
	"math"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

func TestMeasureOrderExcursion(t *testing.T) {
	args := excursionArgs{Entry: 100, Exit: 96}
	rows := []*orm.DataSeries{
		{TimeMS: 60, Values: map[string]any{"low": 98.0, "high": 114.0}},
		{TimeMS: 120, Values: map[string]any{"low": 99.0, "high": 105.0}},
	}
	got := measureOrderExcursion(args, rows, 60, 180, 60)
	if got == nil || got.MAE != .04 || got.MFE != .14 || got.Bars != 2 {
		t.Fatalf("long excursion = %+v", got)
	}
	args.Short = true
	got = measureOrderExcursion(args, rows, 60, 180, 60)
	if got == nil || got.MAE != .14 || got.MFE != .04 {
		t.Fatalf("short excursion = %+v", got)
	}
	if got := measureOrderExcursion(args, rows, 0, 180, 60); got != nil {
		t.Fatalf("missing first bar: %+v", got)
	}
	rows[1].TimeMS = 180
	if got := measureOrderExcursion(args, rows, 60, 180, 60); got != nil {
		t.Fatalf("out-of-range bar: %+v", got)
	}
	rows[1].TimeMS = 120
	for _, invalid := range []any{nil, math.Inf(1), 90.0} {
		rows[1].Values["high"] = invalid
		if got := measureOrderExcursion(args, rows, 60, 180, 60); got != nil {
			t.Fatalf("invalid bar %v: %+v", invalid, got)
		}
	}
}

func TestOrderExcursionRejectsInvalidEpoch(t *testing.T) {
	app := fiber.New()
	deps := runtimeKlineDeps(t, 1)
	op.Fiber(app, op.FiberOptions{}, klineHandlers{deps: &deps}.orderExcursionOp())
	res, err := app.Test(httptest.NewRequest("GET", "/order_excursion?symbol=y&timeframe=1m&entry_ms=1&exit_ms=120001&entry_price=1&exit_price=2", nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != fiber.StatusBadRequest {
		t.Fatalf("status = %d", res.StatusCode)
	}
}

func TestKlineHandlersRejectMissingRuntime(t *testing.T) {
	deps := runtimeKlineDeps(t, 1)
	incomplete := deps
	incomplete.Env = deps.Env.With(func(e *rtenv.Env) { e.Storage = nil })
	for name, h := range map[string]klineHandlers{"nil": {}, "incomplete": {deps: &incomplete}} {
		if err := h.validate(); err == nil {
			t.Fatalf("%s runtime was accepted", name)
		}
	}
	if err := (klineHandlers{deps: &deps}).validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := QuerySeries(t.Context(), nil, SeriesArgs{Source: "kline", SID: 1, TimeFrame: "1m"}); err == nil {
		t.Fatal("series query accepted a nil runtime")
	}
	if _, err := SeriesSchema(nil, "kline", "1m", nil); err == nil {
		t.Fatal("series schema accepted a nil runtime")
	}
	hub := NewWsHub(nil)
	defer func() { hub.Close(); hub.Join() }()
	if _, err := hub.parseSymbol(InstrumentRef{Symbol: "BTC/USDT"}); err == nil {
		t.Fatal("hub without runtime symbols resolved a symbol")
	}
}

func TestExcursionBarStartsFollowTheCalendar(t *testing.T) {
	// crypto: epoch grid, the bars after the entry and before the bar holding the exit
	const base = int64(1_700_000_040_000) // minute aligned
	starts, end, ok := excursionBarStarts(calendar.FullDay, 60, base+1_000, base+181_000)
	if !ok || len(starts) != 2 || starts[0] != base+60_000 || end != base+180_000 {
		t.Fatalf("24x7 starts %v end %v ok %v", starts, end, ok)
	}
	cn, err := calendar.NewFromTemplates(calendar.TemplateSpec{
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}},
		TZ:       "Asia/Shanghai", From: 20240101, To: 20241231,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	loc, _ := time.LoadLocation("Asia/Shanghai")
	ms := func(s string) int64 {
		v, _ := time.ParseInLocation("2006-01-02 15:04", s, loc)
		return v.UnixMilli()
	}
	// 1h bars: 09:30-10:30, 10:30-11:30, 13:00-14:00, 14:00-15:00. Entered 10:00, exited 14:30:
	// the bars fully after the entry and before the exit bar are 10:30 and 13:00 (the lunch break is skipped)
	starts, _, ok = excursionBarStarts(cn, 3600, ms("2024-02-05 10:00"), ms("2024-02-05 14:30"))
	want := []int64{ms("2024-02-05 10:30"), ms("2024-02-05 13:00")}
	if !ok || len(starts) != 2 || starts[0] != want[0] || starts[1] != want[1] {
		t.Fatalf("a-share starts %v want %v ok %v", starts, want, ok)
	}
	// one day bar per trading day: Friday to the next Tuesday skips the weekend
	starts, _, ok = excursionBarStarts(cn, 86400, ms("2024-02-01 00:00"), ms("2024-02-06 10:00"))
	if !ok || len(starts) != 3 { // Feb 1(entry midnight bucket), Feb 2, Feb 5
		t.Fatalf("daily starts %v ok %v", starts, ok)
	}
}

func measureOrderExcursion(args excursionArgs, rows []*orm.DataSeries, start, end, period int64) *orderExcursion {
	var starts []int64
	for ts := start; ts < end; ts += period {
		starts = append(starts, ts)
	}
	return measureExcursionBars(args, rows, starts)
}
