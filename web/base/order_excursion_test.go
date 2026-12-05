package base

import (
	"math"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/orm"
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
	app.Get("/", getOrderExcursion)
	res, err := app.Test(httptest.NewRequest("GET", "/?exchange=x&symbol=y&timeframe=1m&entry_ms=1&exit_ms=120001&entry_price=1&exit_price=2", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != fiber.StatusBadRequest {
		t.Fatalf("status = %d", res.StatusCode)
	}
}
