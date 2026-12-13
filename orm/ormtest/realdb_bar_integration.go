package ormtest

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const RealDBBarExt = "p51_ext"

type RealDBBarCase struct {
	Family  string
	Ins     *orm.Instrument
	Session bool
}

// realDBBarValue is the deterministic value of a family column of the i-th source bar; nil is NULL and ok=false
// leaves the key out of the row.
func realDBBarValue(field *orm.BarField, i int) (val any, ok bool) {
	if field.ZeroFill {
		if i%4 == 3 {
			return nil, false // missing: written as zero
		}
		if field.Type == "int" {
			return int64(i + 1), true
		}
		return float64(i) + 0.5, true
	}
	switch i % 5 {
	case 3:
		return nil, true // explicit NULL
	case 4:
		return nil, false // missing: written as NULL
	}
	return 100 + float64(i), true
}

// realDBBarRows builds one row per bar time with the OHLCV core, every other family column from
// realDBBarValue and, when ext is set, the extension column.
func RealDBBarRows(ins *orm.Instrument, tf string, times []int64, ext bool) []*orm.DataSeries {
	fam := ins.BarFamily()
	cal := ins.Calendar()
	tfMS := int64(TfSecsForTest(tf)) * 1000
	rows := make([]*orm.DataSeries, 0, len(times))
	for i, ts := range times {
		values := map[string]any{
			"open": 10 + float64(i), "high": 12 + float64(i), "low": 9 + float64(i), "close": 11 + float64(i), "volume": 1 + float64(i%3),
		}
		for _, field := range fam.Extra {
			if val, ok := realDBBarValue(field, i); ok {
				values[field.Name] = val
			}
		}
		if ext {
			values[RealDBBarExt] = float64(i) * 2
		}
		rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: ins.ID, TimeMS: ts, EndMS: cal.Bind(tfMS).BarEnd(ts),
			TimeFrame: tf, Closed: true, Values: values, Ins: ins})
	}
	return rows
}

func TfSecsForTest(tf string) int {
	return map[string]int{"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "1d": 86400}[tf]
}

// realDBStoredValue is what a written value reads back as: a missing ZeroFill column is zero, every other
// missing column NULL.
func RealDBStoredValue(fam *orm.BarFamily, values map[string]any, name string) any {
	return fam.WriteValue(values, name)
}

// realDBExpectAgg aggregates the family columns of the source rows of one bucket by the family rules, the way
// both backends must: NULLs are skipped and a bucket without any value is NULL.
func RealDBExpectAgg(fam *orm.BarFamily, rows []*orm.DataSeries) map[string]any {
	out := make(map[string]any, len(fam.Fields))
	for i := range fam.Fields {
		field := &fam.Fields[i]
		var acc any
		for _, row := range rows {
			val := RealDBStoredValue(fam, row.Values, field.Name)
			if val == nil {
				continue
			}
			if acc == nil {
				acc = val
				continue
			}
			switch field.Agg {
			case "last":
				acc = val
			case "sum":
				if field.Type == "int" {
					acc = acc.(int64) + val.(int64)
				} else {
					acc = acc.(float64) + val.(float64)
				}
			case "max":
				acc = math.Max(acc.(float64), val.(float64))
			case "min":
				acc = math.Min(acc.(float64), val.(float64))
			}
		}
		out[field.Name] = acc
	}
	return out
}

// realDBEventually polls cond for up to 30 seconds: a QuestDB WAL write is visible only after it is applied.
// realDBEnrichVenue is a data venue with the price-limit and the settlement capability.
type RealDBEnrichVenue struct {
	banexg.BanExchange
	Limits      []*banexg.PriceLimit
	Settles     []*banexg.Settlement
	LimitCalls  int
	SettleCalls int
}

func (v *RealDBEnrichVenue) FetchPriceLimits(string, int64, int, map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	v.LimitCalls++
	return v.Limits, nil
}

func (v *RealDBEnrichVenue) FetchSettlements(string, int64, int, map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	v.SettleCalls++
	return v.Settles, nil
}

func RealDBEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func RealDBSameValue(got, want any) bool {
	if g, ok := got.(float64); ok {
		if w, ok := want.(float64); ok {
			return math.Abs(g-w) < 1e-9
		}
	}
	return reflect.DeepEqual(got, want)
}
