package replay

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
)

func TestHistoricalWarmupDispatchesMixedMarketsInCloseOrder(t *testing.T) {
	const initial = 120_000
	clock := btime.NewClockState(true, nil)
	// one linear market: the spot instrument is outside the runtime's markets = reference data
	deps := &data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: clock, Symbols: testMarketCatalog(exg.MarketsOf(testVenue("venue", banexg.MarketLinear)))},
	}
	provider := &data.FeederSet{deps: deps}
	var closed []int64
	makeFeeder := func(kind string) *DBSeriesFeeder {
		return &DBSeriesFeeder{SeriesFeeder: data.SeriesFeeder{Feeder: data.Feeder{
			Instrument: &orm.Instrument{Kind: kind},
			CallBack:   func(event *orm.DataSeries) { closed = append(closed, event.EndMS) },
		}}}
	}
	primary := makeFeeder(orm.KindPerp)
	reference := makeFeeder(orm.KindSpot)
	replay := provider.collectMarketWarmupCallbacks([]*data.WarmJob{{hold: primary}, {hold: reference}}, initial)
	primary.CallBack(&orm.DataSeries{EndMS: 180_000})
	primary.CallBack(&orm.DataSeries{EndMS: 240_000})
	reference.CallBack(&orm.DataSeries{EndMS: 120_000})
	reference.CallBack(&orm.DataSeries{EndMS: 180_000})
	if len(closed) != 0 {
		t.Fatalf("callbacks reached the strategy before warmup collection: %v", closed)
	}
	replay(true)
	if !slices.Equal(closed, []int64{120_000, 180_000, 180_000, 240_000}) || clock.TimeMS() != initial {
		t.Fatalf("replay closes=%v, restored clock=%d", closed, clock.TimeMS())
	}
}
