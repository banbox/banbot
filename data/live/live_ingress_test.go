package live

import (
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
)

// A pair that is unwatched and watched again starts its assembly from the cursor of the new registration, and a
// message of a stream that is not the spider's source bars passes through untouched.
func TestLiveIngressRestartsAssemblyWithTheRegistration(t *testing.T) {
	const startMS = int64(1_700_000_040_000)
	symbols := catalog.NewCatalogForVenue("china")
	if err := symbols.SetInstruments([]*orm.Instrument{{ID: 2, Scope: "china", Kind: orm.KindSpot, Symbol: "RATE_US", AggRules: `{"rate":"avg"}`}}); err != nil {
		t.Fatal(err)
	}
	exs := symbols.Get("china", "RATE_US")
	deps := &data.RuntimeDeps{
		Env:      &rtenv.Env{Symbols: symbols},
		Exchange: noFetchExchange{}, ExchangeName: "china", MarketType: "spot"}
	watcher := &SeriesWatcher{Deps: deps, Symbols: symbols, jobs: make(map[string]map[int32]*WatchJob)}
	p := &LiveProvider{Deps: deps, Symbols: symbols, SeriesWatcher: watcher}
	watcher.setJob("ohlcv", exs.ID, &WatchJob{Ins: exs, TimeFrame: "2m", Since: startMS})
	row := func(ms int64) *orm.DataSeries {
		return &orm.DataSeries{Source: "rates", Sid: exs.ID, TimeMS: ms, EndMS: ms + 60_000, Values: map[string]any{"rate": 1.0}}
	}
	msg := func(rows ...*orm.DataSeries) *spider.SeriesMsg {
		return &spider.SeriesMsg{NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: rows}, Sid: exs.ID, Stream: "ohlcv"}
	}
	if got := p.assembleSource(exs, msg(row(startMS))); got != nil {
		t.Fatalf("a bar of an open bucket produced %+v", got)
	}
	slot := p.ingressSlot(exs.ID)
	if slot.asm == nil || slot.asm.SubNextMS != startMS+60_000 {
		t.Fatalf("assembly cursor = %+v", slot.asm)
	}
	first := slot.asm
	watcher.setJob("ohlcv", exs.ID, nil)
	watcher.setJob("ohlcv", exs.ID, &WatchJob{Ins: exs, TimeFrame: "2m", Since: startMS + 600_000})
	p.assembleSource(exs, msg(row(startMS+600_000)))
	if slot.asm == first || slot.asm.SubNextMS != startMS+660_000 {
		t.Fatalf("a new registration kept the old assembler: %+v", slot.asm)
	}
	other := &spider.SeriesMsg{NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{row(startMS)}}, Sid: exs.ID, Stream: "uohlcv"}
	if got := p.assembleSource(exs, other); got != other {
		t.Fatalf("a message of another stream was changed: %+v", got)
	}
}
