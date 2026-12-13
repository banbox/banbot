package replay

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/data/source"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
)

type observationSource struct {
	*stubSeriesSource
	start int64
	err   error
}

func (s *observationSource) WarmupStart(ctx context.Context, sub *orm.Subscription, anchor int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.start, s.err
}

func TestEventHistoricalReplayObservationWarmupAndTypedValues(t *testing.T) {
	base := newStubRegistrySource("event_replay")
	base.info.TimeFrame = "event"
	base.info.Binding.Fields = []orm.SeriesField{{Name: "value", Type: "int"}, {Name: "nullable", Type: "string"}}
	src := &observationSource{stubSeriesSource: base, start: 40}
	catalog := source.NewDataSourceCatalog()
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	rows := []*orm.DataRecord{
		{Sid: 7, TimeMS: 40, EndMS: 41, Values: map[string]any{"value": int64(9007199254740993), "nullable": nil}},
		{Sid: 7, TimeMS: 80, EndMS: 81, Values: map[string]any{"value": int64(2)}},
		{Sid: 7, TimeMS: 210, EndMS: 211, Values: map[string]any{"value": int64(3)}},
		{Sid: 7, TimeMS: 390, EndMS: 391, Values: map[string]any{"value": int64(4)}},
	}
	var received []*orm.DataSeries
	p := newHistTestProvider(t, histTestDeps(catalog, &config.TimeTuple{StartMS: 100, EndMS: 400}, 100),
		func(evt *orm.DataSeries) { received = append(received, evt) })
	p.seriesRepo = &stubSeriesRepo{queryRows: rows}
	p.seriesBatchRows = 1
	sub := source.Subscription{Source: src.info.Name, Ins: &orm.Instrument{ID: 7}, TimeFrame: "event", WarmupNum: 2}
	if err := p.SetSubscriptions([]source.Subscription{sub}); err != nil {
		t.Fatal(err)
	}
	if len(p.series) != 1 {
		t.Fatal("event stream did not create one reader")
	}
	if err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []data.IHistFeeder { return []data.IHistFeeder{p.series[sub.Key().String()]} }, make(chan int, 1), nil); err != nil {
		t.Fatal(err)
	}
	if len(received) != 4 || !received[0].IsWarmUp || !received[1].IsWarmUp || received[2].IsWarmUp || received[3].IsWarmUp {
		t.Fatalf("wrong event warmup/replay: %+v", received)
	}
	if !reflect.DeepEqual(received[0].Values, rows[0].Values) || received[3].EndMS != 391 {
		t.Fatal("types, NULL, pagination or final batch lost")
	}
}
