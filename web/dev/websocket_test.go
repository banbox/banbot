package dev

import (
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/web/base"
	wsfeed "github.com/banbox/banbot/web/workspace/devws"

	devws "github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
	"github.com/gorilla/websocket"
)

// dialDevWs serves the dev socket of server and returns a browser-side connection once the hub admitted it.
func dialDevWs(t *testing.T, server *DevServer) *websocket.Conn {
	t.Helper()
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Get("/ws", devws.New(server.onWsDev))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- app.Listener(listener) }()
	browser, _, err := websocket.DefaultDialer.Dial("ws://"+listener.Addr().String()+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = browser.Close()
		_ = app.Shutdown()
		<-serverDone
	})
	deadline := time.Now().Add(2 * time.Second)
	for server.WsHub.Clients() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("websocket client was not admitted")
		}
		time.Sleep(time.Millisecond)
	}
	return browser
}

func TestPublishWSConcurrentAndNeverBlocksOnAStalledClient(t *testing.T) {
	server := newDevServer(DevDeps{})
	stalled := dialDevWs(t, server) // never read: its socket buffers fill up
	healthy := dialDevWs(t, server)
	payload := strings.Repeat("x", 1<<20)
	start := time.Now()
	var writers sync.WaitGroup
	for i := 0; i < 4; i++ {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for j := 0; j < 8; j++ {
				server.PublishWS(base.ErrorTopic.Frame(payload))
			}
		}()
	}
	writers.Wait()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("publishers blocked behind a stalled client: %v", d)
	}
	_ = healthy.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, raw, err := healthy.ReadMessage(); err != nil || !strings.Contains(string(raw), `"topic":"error"`) {
		t.Fatalf("healthy client got %v %.40s", err, raw)
	}
	_ = stalled
}

func TestStatusRequestAndBroadcast(t *testing.T) {
	server := newDevServer(DevDeps{})
	browser := dialDevWs(t, server)
	server.SetStatus(wsfeed.ServerStatus{DirtyBin: true})
	if err := browser.WriteJSON(map[string]any{"action": "status", "id": "m1"}); err != nil {
		t.Fatal(err)
	}
	_ = browser.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, raw, err := browser.ReadMessage(); err != nil || string(raw) != `{"topic":"status","id":"m1","data":{"dirtyBin":true,"building":false}}` {
		t.Fatalf("status reply: %v %s", err, raw)
	}
	server.PublishBtProgress(7, 0.5)
	if _, raw, err := browser.ReadMessage(); err != nil || string(raw) != `{"topic":"btPrg","data":{"taskId":7,"progress":0.5}}` {
		t.Fatalf("btPrg: %v %s", err, raw)
	}
	if err := browser.WriteJSON(map[string]any{"action": "nope"}); err != nil {
		t.Fatal(err)
	}
	if _, raw, err := browser.ReadMessage(); err != nil || !strings.Contains(string(raw), `unsupported action`) {
		t.Fatalf("error reply: %v %s", err, raw)
	}
}

func TestDevServersIsolateStatusClientsAndStop(t *testing.T) {
	first := newDevServer(DevDeps{})
	second := newDevServer(DevDeps{})
	firstBrowser := dialDevWs(t, first)
	secondBrowser := dialDevWs(t, second)

	first.SetStatus(wsfeed.ServerStatus{DirtyBin: true})
	first.BroadcastStatus()
	_ = firstBrowser.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, payload, err := firstBrowser.ReadMessage(); err != nil || !strings.Contains(string(payload), `"dirtyBin":true`) {
		t.Fatalf("first server did not receive its status: %v %s", err, payload)
	}
	if got := second.Status(); got != (wsfeed.ServerStatus{}) {
		t.Fatalf("second server inherited first server status: %+v", got)
	}

	first.Stop()
	deadline := time.Now().Add(time.Second)
	for first.WsHub.Clients() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if first.WsHub.Clients() != 0 {
		t.Fatal("stopping first server did not close its client")
	}
	second.PublishHeavy("second", 1)
	_ = secondBrowser.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, payload, err := secondBrowser.ReadMessage(); err != nil || !strings.Contains(string(payload), `"second"`) {
		t.Fatalf("second server stopped with first: %v %s", err, payload)
	}
}

func TestDevServerStopJoinsWebSocketHandler(t *testing.T) {
	server := newDevServer(DevDeps{})
	dialDevWs(t, server)
	server.Stop()
	joined := make(chan struct{})
	go func() {
		server.Join()
		close(joined)
	}()
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("Join did not wait for the websocket handler to exit")
	}
}
