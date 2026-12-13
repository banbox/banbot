package base

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/fasthttp/websocket"
	"github.com/gofiber/fiber/v2"
)

func TestRuntimeSeriesCatalogDoesNotReadLegacyCatalog(t *testing.T) {
	first, second := datasource.NewDataSourceCatalog(), datasource.NewDataSourceCatalog()
	info := &orm.SeriesInfo{Name: "runtime_web_metric", TimeFrame: "1d", Binding: orm.SeriesBinding{Table: "runtime_web_metric", TimeColumn: "time", EndColumn: "end_ms", Fields: []orm.SeriesField{{Name: "value", Type: "float"}, {Name: "label", Type: "string"}}}}
	if err := first.RegisterFuncDataSource(info, func(context.Context, *series.DataSub, int64, int64) ([]*orm.DataRecord, error) { return nil, nil }, nil); err != nil {
		t.Fatal(err)
	}
	got, _, err := resolveSeriesQueryInfoWithCatalog(first, info.Name, "1d", []string{"label"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Binding.Fields) != 1 || got.Binding.Fields[0].Name != "label" {
		t.Fatalf("fields = %#v", got.Binding.Fields)
	}
	if _, _, err := resolveSeriesQueryInfoWithCatalog(second, info.Name, "1d", nil); err == nil {
		t.Fatal("second runtime discovered first runtime's data source")
	}
	if len(info.Binding.Fields) != 2 {
		t.Fatal("query mutated catalog metadata")
	}
}

func TestRuntimeWsHubPreservesFieldsAndJoinsConcurrentClose(t *testing.T) {
	symbols := ormCatalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{{ID: 7, Scope: "owned", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}}); err != nil {
		t.Fatal(err)
	}
	hub := NewWsHub(&data.RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols},
	})
	app := fiber.New()
	RegApiWebsocketWithHub(app.Group("/api/ws"), hub)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan struct{})
	go func() { defer close(serverDone); _ = app.Listener(listener) }()
	defer func() { hub.Close(); hub.Join(); _ = app.Shutdown(); <-serverDone }()
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+listener.Addr().String()+"/api/ws/ohlcv", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.WriteJSON(map[string]any{"action": "subscribe", "sid": 7}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		ready := hub.hub.Subscribed(7)
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("subscription not admitted")
		}
		time.Sleep(time.Millisecond)
	}
	msg := &dataspider.SeriesMsg{Sid: 7, Market: "spot", NotifySeries: dataspider.NotifySeries{TFSecs: 60, Rows: []*orm.DataSeries{{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"label": "custom", "nullable": nil, "count": int64(3)}}}}}
	hub.Publish(msg)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"label":"custom"`)) || !bytes.Contains(raw, []byte(`"nullable":null`)) {
		t.Fatalf("custom fields lost: %s", raw)
	}
	published := make(chan struct{})
	go func() {
		defer close(published)
		for range 100 {
			hub.Publish(msg)
		}
	}()
	hub.Close()
	joined := make(chan struct{})
	go func() { hub.Join(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(2 * time.Second):
		t.Fatal("hub close failed to join socket and writer")
	}
	<-published
}
