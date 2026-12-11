package live

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"golang.org/x/crypto/bcrypt"
)

const wp12Secret = "test-auth-secret"

func TestSecureEqual(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"pwd", "pwd", true},
		{"pwd", "pwd2", false},
		{"pwd", "", false},
		{"", "", true},
		{"a", "A", false},
	}
	for _, c := range cases {
		if got := secureEqual(c.a, c.b); got != c.want {
			t.Fatalf("secureEqual(%q,%q)=%v want %v", c.a, c.b, got, c.want)
		}
	}
}

func TestStartAPIServerRejectsEmptyJWTSecret(t *testing.T) {
	for _, secret := range []string{"", "   "} {
		cfg := &config.APIServerConfig{Enable: true, BindIPAddr: "127.0.0.1", Port: -1, JWTSecretKey: secret}
		server, err := startAPIServer(nil, cfg, testHandlerDeps(t))
		if err == nil || server != nil {
			t.Fatalf("secret %q: got server=%v err=%v; want config error", secret, server, err)
		}
	}
}

func TestWP12LoginPasswordAndHash(t *testing.T) {
	password := strings.Repeat("x", 72)
	rawHash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	hash := string(rawHash)
	cfg := &config.APIServerConfig{JWTSecretKey: wp12Secret, LoginGuard: config.LoginGuardConfig{MaxFailures: 1000}, Users: []*config.UserConfig{
		nil,
		{Username: "legacy", Password: "old", AccRoles: map[string]string{"acc": "legacy"}},
		{Username: "hashed", Password: "stale", PasswordHash: hash, AccRoles: map[string]string{"acc": "admin"}},
		{Username: "malformed", Password: "stale", PasswordHash: "invalid"},
		{Username: "blocked", PasswordHash: hash, AllowIPs: []string{"192.0.2.1"}},
	}}
	deps := testHandlerDeps(t)
	deps.Config = config.NewSnapshot(&config.Config{APIServer: cfg, Accounts: map[string]*config.AccountConfig{
		"acc": {APIServer: &config.AccPwdRole{PasswordHash: hash, Role: "trade"}},
	}})
	app := fiber.New()
	newAPIHandlers(deps).regApiPub(app.Group("/api"))
	for _, tc := range []struct {
		user, password, role string
	}{
		{"legacy", "old", "legacy"},
		{"legacy", "wrong", ""},
		{"hashed", password, "admin"},
		{"hashed", password + "x", ""},
		{"hashed", hash, ""},
		{"hashed", "stale", ""},
		{"malformed", "stale", ""},
		{"blocked", password, ""},
		{"acc", password, "trade"},
		{"unknown", password, ""},
	} {
		body, err := json.Marshal(map[string]string{"username": tc.user, "password": tc.password})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		response := wp12Request(t, app, req)
		if tc.role == "" {
			if response.StatusCode != http.StatusUnauthorized {
				t.Fatalf("%s login status = %d", tc.user, response.StatusCode)
			}
			continue
		}
		var result struct {
			Token    string
			Accounts map[string]string
		}
		if err := json.NewDecoder(response.Body).Decode(&result); err != nil ||
			response.StatusCode != http.StatusOK || result.Token == "" || result.Accounts["acc"] != tc.role {
			t.Fatalf("%s login status = %d, accounts = %v, error = %v", tc.user, response.StatusCode, result.Accounts, err)
		}
	}
}

func TestWP12LegacyWriteRouteRoles(t *testing.T) {
	for _, strict := range []bool{false, true} {
		t.Run(strconv.FormatBool(strict), func(t *testing.T) {
			cfg := &config.APIServerConfig{EnforceLegacyWriteRoles: strict}
			for _, role := range []string{"admin", "TrAdE", "operate", "viewer", ""} {
				cfg.Users = append(cfg.Users, &config.UserConfig{
					Username: "user-" + role, AccRoles: map[string]string{"acc": role},
				})
			}
			deps := testHandlerDeps(t)
			deps.Config = config.NewSnapshot(&config.Config{APIServer: cfg})
			h := newAPIHandlers(deps)
			app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
			h.regApiBiz(app.Group("/api/bot", h.authMiddleware(wp12Secret)))
			for _, route := range []struct{ path, role string }{
				{"exit_order", "trade"}, {"close_exg_pos", "trade"}, {"delay_entry", "trade"},
				{"calc_profits", "trade"}, {"refresh_wallet", "operate"}, {"start_down_trade", "operate"},
			} {
				for _, user := range cfg.Users {
					token := wp12Token(t, user.Username, time.Now().Add(time.Hour))
					for _, account := range []string{"acc", "foreign"} {
						req := httptest.NewRequest(http.MethodPost, "/api/bot/"+route.path, strings.NewReader("{"))
						req.Header.Set("Content-Type", "application/json")
						req.Header.Set("X-Authorization", "Bearer "+token)
						req.Header.Set("X-Account", account)
						rsp := wp12Request(t, app, req)
						role := user.AccRoles[account]
						if account == "foreign" && !strict && route.path != "calc_profits" && route.path != "refresh_wallet" {
							// These legacy handlers validate the body before checking membership.
							continue
						}
						blocked := account == "foreign" || strict && role != "admin" && !strings.EqualFold(role, route.role)
						if (rsp.StatusCode == http.StatusForbidden) != blocked {
							t.Errorf("%s %q on %s: status = %d, want forbidden = %t", route.path, role, account, rsp.StatusCode, blocked)
						}
					}
				}
			}
		})
	}
}

func TestStrategyCallStrictWriteRoles(t *testing.T) {
	for _, tc := range []struct {
		name   string
		strict bool
		role   string
		want   int
	}{
		{"managed reader", true, "read", http.StatusForbidden},
		{"operator", true, "operate", http.StatusForbidden},
		{"trader", true, "TrAdE", http.StatusBadRequest},
		{"admin", true, "admin", http.StatusBadRequest},
		{"legacy reader", false, "read", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deps := testHandlerDeps(t)
			deps.Strategies = strat.NewState()
			deps.Config = config.NewSnapshot(&config.Config{APIServer: &config.APIServerConfig{
				EnforceLegacyWriteRoles: tc.strict,
				Users:                   []*config.UserConfig{{Username: "fixture", Password: "fixture-password", AccRoles: map[string]string{"acc": tc.role}}},
			}})
			app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
			newAPIHandlers(deps).regApiPub(app.Group("/api"))
			req := httptest.NewRequest(http.MethodPost, "/api/strat_call", strings.NewReader(`{"token":"fixture-password"}`))
			response := wp12Request(t, app, req)
			if response.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", response.StatusCode, tc.want)
			}
		})
	}
}

func TestWP12ChartAPIAuthentication(t *testing.T) {
	for _, public := range []bool{false, true} {
		t.Run(strconv.FormatBool(public), func(t *testing.T) {
			cfg := &config.APIServerConfig{AllowUnauthenticatedChartAPI: public, Users: []*config.UserConfig{
				{Username: "reader"},
				{Username: "blocked", AllowIPs: []string{"192.0.2.1"}},
			}}
			deps := testHandlerDeps(t)
			deps.Config = config.NewSnapshotWithDirs(&config.Config{APIServer: cfg}, t.TempDir(), "")
			h := newAPIHandlers(deps)
			app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler, DisableStartupMessage: true})
			hub := h.regChartAPI(app, h.authMiddleware(wp12Secret), cfg)
			defer func() { hub.Close(); hub.Join() }()
			valid := wp12Token(t, "reader", time.Now().Add(time.Hour))
			for _, route := range []struct {
				method, path string
				want         int
			}{
				{http.MethodGet, "/api/kline/all_inds", http.StatusOK},
				{http.MethodGet, "/api/kline/csv/list", http.StatusOK},
				{http.MethodPost, "/api/kline/csv/upload", http.StatusBadRequest},
			} {
				for _, token := range []string{"", "invalid", valid, wp12Token(t, "blocked", time.Now().Add(time.Hour))} {
					req := httptest.NewRequest(route.method, route.path, nil)
					if token != "" {
						req.Header.Set("X-Authorization", "Bearer "+token)
					}
					want := route.want
					if !public && token != valid {
						want = http.StatusUnauthorized
					}
					if got := wp12Request(t, app, req).StatusCode; got != want {
						t.Errorf("%s status = %d, want %d", route.path, got, want)
					}
				}
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- app.Listener(listener) }()
			defer func() {
				_ = app.ShutdownWithTimeout(2 * time.Second)
				_ = listener.Close()
				<-done
			}()
			for _, tc := range []struct {
				name, token string
				ok, expires bool
			}{
				{"missing", "", public, false},
				{"expired", wp12Token(t, "reader", time.Now().Add(-time.Minute)), public, false},
				{"valid", valid, true, false},
				{"unknown", wp12Token(t, "removed", time.Now().Add(time.Hour)), public, false},
				{"expires after handshake", wp12Token(t, "reader", time.Now().Add(2*time.Second)), true, !public},
			} {
				t.Run(tc.name, func(t *testing.T) {
					dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second, Subprotocols: []string{"banbot.ohlcv.v1"}}
					if tc.token != "" {
						dialer.Subprotocols = append(dialer.Subprotocols, "bearer."+tc.token)
					}
					conn, rsp, err := dialer.Dial("ws://"+listener.Addr().String()+"/api/ws/ohlcv", nil)
					if rsp != nil {
						defer rsp.Body.Close()
					}
					if !tc.ok {
						if err == nil || rsp == nil || rsp.StatusCode != http.StatusUnauthorized {
							t.Fatalf("response = %v, error = %v", rsp, err)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					if conn.Subprotocol() != "banbot.ohlcv.v1" {
						t.Fatalf("protocol = %q", conn.Subprotocol())
					}
					if tc.expires {
						_ = conn.SetReadDeadline(time.Now().Add(4 * time.Second))
						_, _, err = conn.ReadMessage()
						if timeout, ok := err.(net.Error); err == nil || (ok && timeout.Timeout()) {
							t.Fatalf("server did not close expired WebSocket: %v", err)
						}
					}
				})
			}
		})
	}
}

func wp12Request(t *testing.T, app *fiber.App, req *http.Request) *http.Response {
	t.Helper()
	response, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	return response
}

func wp12Token(t *testing.T, user string, expires time.Time) string {
	t.Helper()
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, AuthClaims{
		User:             user,
		RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(expires)},
	}).SignedString([]byte(wp12Secret))
	if err != nil {
		t.Fatal(err)
	}
	return token
}
