package live

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banexg"
	"github.com/gofiber/fiber/v2"
	"github.com/gorilla/websocket"
)

func TestDashboardWebSocketAuthenticationSubscriptionAndShutdown(t *testing.T) {
	const secret = "dashboard-test-secret"
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSpec(&config.Config{APIServer: &config.APIServerConfig{
		Users: []*config.UserConfig{{Username: "viewer", AccRoles: map[string]string{"acc": "read"}}},
	}})
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	dashboard.RegisterDashboardCredentials(app)
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(secret)))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- app.Listener(listener) }()
	t.Cleanup(func() {
		_ = app.ShutdownWithTimeout(2 * time.Second)
		_ = listener.Close()
		<-done
	})
	url := "ws://" + listener.Addr().String() + "/api/bot/ws"
	token, err := access.CreateAuthToken("viewer", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	dial := func(token, account, topics string) (*websocket.Conn, *http.Response, error) {
		dialer := websocket.Dialer{HandshakeTimeout: 3 * time.Second, Subprotocols: []string{dashboard.DashboardProtocol}}
		if token != "" {
			dialer.Subprotocols = append(dialer.Subprotocols, "bearer."+token)
		}
		if account != "" {
			dialer.Subprotocols = append(dialer.Subprotocols, "account."+base64.RawURLEncoding.EncodeToString([]byte(account)))
		}
		return dialer.Dial(url+"?topics="+topics, nil)
	}
	for _, tc := range []struct {
		name, token, account, topics string
		status                       int
	}{
		{"missing token", "", "acc", "orders", http.StatusUnauthorized},
		{"invalid token", "invalid", "acc", "orders", http.StatusUnauthorized},
		{"wrong account", token, "other", "orders", http.StatusForbidden},
		{"invalid topic", token, "acc", "private", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, rsp, err := dial(tc.token, tc.account, tc.topics)
			if conn != nil {
				_ = conn.Close()
			}
			if rsp != nil {
				defer rsp.Body.Close()
			}
			if err == nil || rsp == nil || rsp.StatusCode != tc.status {
				t.Fatalf("handshake: response=%v error=%v, want status %d", rsp, err, tc.status)
			}
		})
	}
	first, _, err := dial(token, "acc", "orders")
	if err != nil {
		t.Fatal(err)
	}
	_ = first.Close()
	conn, _, err := dial(token, "acc", "orders")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.Subprotocol() != dashboard.DashboardProtocol {
		t.Fatalf("negotiated %q", conn.Subprotocol())
	}
	var event dashboard.DashboardEvent
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err := readDashboardEvent(conn, &event); err != nil || !event.Snapshot || len(event.Topics) != 1 || event.Topics[0] != "orders" {
		t.Fatalf("snapshot=%+v error=%v", event, err)
	}
	event = dashboard.DashboardEvent{}
	if err := readDashboardEvent(conn, &event); err != nil || event.Snapshot || event.Seq != 0 || len(event.Topics) != 1 || event.Topics[0] != "orders" {
		t.Fatalf("periodic event=%+v error=%v", event, err)
	}

	wallet := biz.InitFakeWallets(deps)
	update := func(value float64) {
		acct.UpdateWalletByBalancesWithRuntime(wallet, &banexg.Balances{Assets: map[string]*banexg.Asset{
			"USD": {Free: value, Total: value},
		}})
	}
	read := func(c *websocket.Conn, seq uint64, snapshot bool) {
		t.Helper()
		var frame dashboard.DashboardEvent
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		if err := readDashboardEvent(c, &frame); err != nil || frame.Seq != seq || frame.Snapshot != snapshot ||
			len(frame.Topics) != 1 || frame.Topics[0] != "balance" || frame.Change != nil {
			t.Fatalf("balance frame=%+v error=%v, want seq %d snapshot %t", frame, err, seq, snapshot)
		}
	}
	ws, _, err := dial(token, "acc", "balance")
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	read(ws, 0, true)
	update(100)
	read(ws, 1, false)
	update(90)
	read(ws, 2, false)
	_ = ws.Close()
	update(80)
	resumed, _, err := dial(token, "acc", "balance")
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	read(resumed, 0, true)
	update(70)
	read(resumed, 1, false)

	if err := app.ShutdownWithTimeout(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("connection still sending after shutdown")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatalf("connection stayed open after shutdown: %v", err)
	}
}

// readDashboardEvent reads one events-topic frame and decodes its payload.
func readDashboardEvent(c *websocket.Conn, out *dashboard.DashboardEvent) error {
	var frame struct {
		Topic string          `json:"topic"`
		Data  json.RawMessage `json:"data"`
	}
	if err := c.ReadJSON(&frame); err != nil {
		return err
	}
	if frame.Topic != dashboard.TopicEvents.Name {
		return fmt.Errorf("unexpected topic %q", frame.Topic)
	}
	return json.Unmarshal(frame.Data, out)
}
