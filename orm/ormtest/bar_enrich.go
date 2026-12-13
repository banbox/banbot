package ormtest

import (
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// enrichPlainVenue is a venue without any reference-data capability.
type EnrichPlainVenue struct {
	banexg.BanExchange
}

type enrichCall struct {
	Symbol string
	since  int64
	until  int64
}

// enrichLimitVenue serves daily price limits.
type EnrichLimitVenue struct {
	banexg.BanExchange
	Limits []*banexg.PriceLimit
	Calls  []enrichCall
}

func (v *EnrichLimitVenue) FetchPriceLimits(symbol string, since int64, _ int, params map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	until, _ := params[banexg.ParamUntil].(int64)
	v.Calls = append(v.Calls, enrichCall{Symbol: symbol, since: since, until: until})
	var out []*banexg.PriceLimit
	for _, item := range v.Limits {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
		}
	}
	return out, nil
}

// enrichSettleVenue serves daily settlements, at most page records per request (0: all).
type EnrichSettleVenue struct {
	banexg.BanExchange
	Settles []*banexg.Settlement
	Page    int
	Calls   []enrichCall
}

func (v *EnrichSettleVenue) FetchSettlements(symbol string, since int64, _ int, params map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	until, _ := params[banexg.ParamUntil].(int64)
	v.Calls = append(v.Calls, enrichCall{Symbol: symbol, since: since, until: until})
	var out []*banexg.Settlement
	for _, item := range v.Settles {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
			if v.Page > 0 && len(out) == v.Page {
				break
			}
		}
	}
	return out, nil
}

// enrichFullVenue has both capabilities and counts every request.
type EnrichFullVenue struct {
	banexg.BanExchange
	Requests int
}

func (v *EnrichFullVenue) FetchPriceLimits(string, int64, int, map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	v.Requests++
	return nil, nil
}

func (v *EnrichFullVenue) FetchSettlements(string, int64, int, map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	v.Requests++
	return nil, nil
}

func EnrichUTCDate(t testing.TB, date string) int64 {
	t.Helper()
	at, err := time.ParseInLocation("2006-01-02", date, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

func EnrichRow(ins *orm.Instrument, tf string, timeMS int64) *orm.DataSeries {
	return &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: ins.ID, Ins: ins, TimeFrame: tf, TimeMS: timeMS, Closed: true,
		Values: map[string]any{"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0}}
}

func EnrichWant(t *testing.T, row *orm.DataSeries, name string, want map[string]float64) {
	t.Helper()
	for _, field := range []string{orm.FieldPreClose, orm.FieldLimitUp, orm.FieldLimitDown, orm.FieldSettle, orm.FieldPreSettle, orm.FieldOpenInterest} {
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

func EnrichFutureCalendar(t testing.TB) *calendar.Calendar {
	return TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: calendar.KindRegular, Start: 9 * 60, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60},
		},
	}, true)
}
