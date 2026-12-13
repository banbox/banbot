package live

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/gofiber/fiber/v2"
	"github.com/gorilla/websocket"
)

type dashboardLifecycleFixture struct {
	journal   *lifecycle.Journal
	readOwner func(context.Context) *lifecycle.Snapshot
}

func (f dashboardLifecycleFixture) DashboardLifecycle(account string) (*lifecycle.Journal, func(context.Context) *lifecycle.Snapshot) {
	if account != "acc" {
		return nil, nil
	}
	return f.journal, f.readOwner
}

func lifecycleDashboardApp(t *testing.T, readOwner func(context.Context) *lifecycle.Snapshot) (*fiber.App, *lifecycle.Journal, string) {
	t.Helper()
	const secret = "lifecycle-test-secret"
	journal := lifecycle.Open(filepath.Join(t.TempDir(), "robot.json"))
	if journal == nil {
		t.Fatal("could not open robot lifecycle journal")
	}
	t.Cleanup(func() { journal.Finish(nil) })
	journal.Record("startup", "started")
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSnapshot(&config.Config{APIServer: &config.APIServerConfig{
		Users: []*config.UserConfig{{Username: "viewer", AccRoles: map[string]string{"acc": "read", "other": "read"}}},
	}})
	h := newAPIHandlers(deps)
	h.Lifecycle = dashboardLifecycleFixture{journal: journal, readOwner: readOwner}
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	dashboard.RegisterDashboardCredentials(app)
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(secret)))
	token, err := access.CreateAuthToken("viewer", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	return app, journal, token
}

func TestLifecycleHTTPAccountAccess(t *testing.T) {
	app, _, token := lifecycleDashboardApp(t, func(context.Context) *lifecycle.Snapshot {
		return &lifecycle.Snapshot{Current: &lifecycle.Run{StartedMS: 123}}
	})
	for _, tc := range []struct {
		name, token, account string
		status               int
	}{
		{"missing token", "", "acc", http.StatusUnauthorized},
		{"account outside user roles", token, "private", http.StatusForbidden},
		{"account outside robot", token, "other", http.StatusForbidden},
		{"robot account", token, "acc", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/bot/lifecycle", nil)
			req.Header.Set("X-Account", tc.account)
			if tc.token != "" {
				req.Header.Set("X-Authorization", "Bearer "+tc.token)
			}
			res := wp12Request(t, app, req)
			defer res.Body.Close()
			if res.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", res.StatusCode, tc.status)
			}
			if tc.status != http.StatusOK {
				return
			}
			if got := res.Header.Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			var body struct {
				Robot, Owner lifecycle.Snapshot
			}
			if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.Robot.Current == nil || !slices.ContainsFunc(body.Robot.Current.Events, func(event lifecycle.Event) bool {
				return event.Kind == "startup" && event.Result == "started"
			}) {
				t.Fatalf("missing robot startup event: %+v", body.Robot.Current)
			}
			if body.Owner.Current == nil || body.Owner.Current.StartedMS != 123 {
				t.Fatalf("unexpected owner snapshot: %+v", body.Owner.Current)
			}
		})
	}
}

func TestLifecycleWebSocketPushesJournalChanges(t *testing.T) {
	app, journal, token := lifecycleDashboardApp(t, nil)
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

	dialer := websocket.Dialer{
		HandshakeTimeout: 3 * time.Second,
		Subprotocols: []string{
			dashboard.DashboardProtocol, "bearer." + token,
			"account." + base64.RawURLEncoding.EncodeToString([]byte("acc")),
		},
	}
	conn, res, err := dialer.Dial("ws://"+listener.Addr().String()+"/api/bot/ws?topics=lifecycle", nil)
	if err != nil {
		if res != nil {
			res.Body.Close()
		}
		t.Fatal(err)
	}
	defer conn.Close()
	read := func(snapshot bool) {
		t.Helper()
		var frame dashboard.DashboardEvent
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := readDashboardEvent(conn, &frame); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(frame.Topics, []string{"lifecycle"}) || frame.Snapshot != snapshot || frame.Seq != 0 || frame.Change != nil {
			t.Fatalf("frame = %+v, want lifecycle invalidation with snapshot=%t", frame, snapshot)
		}
	}
	read(true)
	journal.BeginStop()
	read(false)
	journal.Finish(nil)
	read(false)
}
