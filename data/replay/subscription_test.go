package replay

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

func TestGenericKlineFieldsWarmupTypesAndAdjustmentWithoutJobs(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	fields := []string{"integer", "label", "flag", "nullable"}
	var got *orm.DataSeries
	base := data.Feeder{Instrument: exs, Deps: &data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, IsWarmUp: true, CallBack: func(row *orm.DataSeries) { got = row }}
	feeder := &data.DBSeriesFeeder{SeriesFeeder: data.SeriesFeeder{Feeder: base}, TfSeriesLoader: &data.TfSeriesLoader{}}
	configureKlineSubscriptions(feeder, []source.Subscription{{Source: orm.SeriesSourceKline, Ins: exs, TimeFrame: "1h", Fields: fields}}, 3)
	feeder.Feeder.ReadKlineFields = func(_ *orm.Instrument, _ string, projected []string, _, _ int64) ([]*orm.DataSeries, *errs.Error) {
		for _, name := range fields {
			found := false
			for _, f := range projected {
				if f == name {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing field %s in %v", name, projected)
			}
		}
		return []*orm.DataSeries{{TimeMS: 100, Values: map[string]any{"integer": int64(9), "label": "x", "flag": true, "nullable": nil}}}, nil
	}
	row := &orm.DataSeries{TimeMS: 100, EndMS: 3_600_100, Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0}}
	// an adjusted bar carries its adjustment itself
	adj := &orm.AdjInfo{Factor: 2, Share: 1, CumFactor: 1, VolFactor: 1}
	row.Adj = adj
	if err := feeder.Feeder.FireCallBacks("1h", 3_600_000, []*orm.DataSeries{row}); err != nil {
		t.Fatal(err)
	}
	if got == nil || !got.Closed || !got.IsWarmUp || got.Adj != adj {
		t.Fatalf("warm/closed/adjustment lost: %+v", got)
	}
	want := map[string]any{"integer": int64(9), "label": "x", "flag": true, "nullable": nil}
	for name, val := range want {
		value, present := got.Values[name]
		if !present || !reflect.DeepEqual(value, val) {
			t.Fatalf("field %s lost type/null: %T %v", name, value, value)
		}
	}
	if _, present := got.Values["missing"]; present {
		t.Fatal("missing field became present")
	}
	if feeder.TfSeriesLoader.BatchRows != 3 {
		t.Fatal("kline page bound not configured")
	}
}
