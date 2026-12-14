package live

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banbot/rtenv"
)

// Rows published by a spider reach the OnDataMsg of a watcher over a real socket with their types intact, in order.
func TestSpiderToWatcherOverSocketKeepsValueTypes(t *testing.T) {
	server := banio.NewServerIO("127.0.0.1:0", "")
	go func() { _ = server.RunForever(0, 0) }()
	deadline := time.Now().Add(2 * time.Second)
	for server.ListenAddr() == "" {
		if time.Now().After(deadline) {
			t.Fatal("server did not bind")
		}
		time.Sleep(time.Millisecond)
	}
	sp := spider.NewLiveSpider(server, nil, nil)
	defer func() { server.Stop(); server.Join() }()

	ins := &orm.Instrument{ID: 31, Scope: "alpha", Kind: orm.KindSpot, Symbol: "AAA/USDT"}
	symbols := catalog.NewCatalogForVenue("alpha")
	if err := symbols.SetInstruments([]*orm.Instrument{ins}); err != nil {
		t.Fatal(err)
	}
	state, err := core.NewState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	state.SetMode(core.ModeLive)
	deps := &data.RuntimeDeps{Env: &rtenv.Env{Core: state, Symbols: symbols, Clock: btime.NewClockState(false, nil)},
		ExchangeName: "alpha", MarketType: "spot"}
	w, werr := NewSeriesWatcher(deps, server.ListenAddr())
	if werr != nil {
		t.Fatal(werr)
	}
	got := make(chan *spider.SeriesMsg, 16)
	w.OnDataMsg = func(m *spider.SeriesMsg) { got <- m }
	go func() { _ = w.RunForever() }()
	defer func() { _ = w.Close(); w.Join() }()

	w.setJob("ohlcv", ins.ID, &WatchJob{Ins: ins, Symbol: ins.Symbol, TimeFrame: "1m"})
	w.setPairIdentity(ins.ID, "alpha", "spot")
	topic := banio.Topic{Kind: spider.KindOHLCV, Venue: "alpha", Market: "spot", Symbol: ins.Symbol}
	if e := w.sendInit(banio.TopicsMsg(false, []banio.Topic{topic})); e != nil {
		t.Fatal(e)
	}
	id, _ := server.WireTopic(topic)
	for !server.WireWanted(id) {
		if time.Now().After(deadline.Add(2 * time.Second)) {
			t.Fatal("subscription never arrived")
		}
		time.Sleep(time.Millisecond)
	}
	if !w.WireReady() {
		time.Sleep(50 * time.Millisecond)
	}
	for i := 0; i < 20; i++ {
		ms := int64(i) * 60_000
		row := &orm.DataSeries{Source: "kline", Sid: ins.ID, TimeMS: ms, EndMS: ms + 60_000, TimeFrame: "1m", Closed: true,
			Values: map[string]any{"close": 5.0, "trades": int64(1<<53 + 1 + i), "gap": nil, "nan": math.NaN()}}
		if e := sp.PublishSeries(topic, ins.ID, 60, 60, []*orm.DataSeries{row}); e != nil {
			t.Fatal(e)
		}
	}
	for i := 0; i < 20; i++ {
		select {
		case m := <-got:
			row := m.Rows[0]
			if m.Sid != ins.ID || m.Stream != "ohlcv" || m.TFSecs != 60 || row.TimeMS != int64(i)*60_000 || row.Ins == nil || row.Ins.ID != ins.ID {
				t.Fatalf("message %d = %+v row %+v", i, m, row)
			}
			if row.Values["close"] != 5.0 || row.Values["trades"] != int64(1<<53+1+i) || row.Values["gap"] != nil || !math.IsNaN(row.Values["nan"].(float64)) {
				t.Fatalf("values changed on the wire: %#v", row.Values)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("message %d missing", i)
		}
	}
}
