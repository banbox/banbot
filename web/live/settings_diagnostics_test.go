package live

import (
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/safeguard"
	"github.com/gofiber/fiber/v2"
)

func TestSettingsNotificationsAccountIsolation(t *testing.T) {
	const secret = "settings-jwt-secret"
	cfg := &config.Config{
		APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
			{Username: "reader", AccRoles: map[string]string{"acc": "guest"}},
		}},
		RPCChannels: map[string]map[string]any{
			"account-template": {"type": "mail", "disable": true, "password": "smtp-secret"},
			"channel-key-secret": {
				"type": "telegram", "token": "telegram-secret", "chat_id": "recipient-secret",
				"msg_types": []any{"event-secret"}, "keywords": []any{"keyword-secret"},
			},
			"other-channel": {"type": "wework", "accounts": []any{"other"}, "corp_secret": "corp-secret"},
			"custom":        {"type": "unsupported-type-secret"},
			"invalid":       {"type": "mail", "accounts": "invalid-filter"},
		},
		Accounts: map[string]*config.AccountConfig{
			"acc": {RPCChannels: []map[string]any{
				{"name": "account-template", "disable": false, "touser": "account-recipient-secret"},
				{"name": "other-channel", "accounts": []any{"other"}},
			}},
			"other": {RPCChannels: []map[string]any{
				{"name": "other-channel", "type": "email", "accounts": []any{"acc"}},
			}},
		},
	}
	deps := testHandlerDeps(t)
	deps.Config = config.NewSpecWithDirs(cfg, t.TempDir(), "")
	h := newAPIHandlers(deps)
	app := fiber.New()
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(secret)))
	token, err := access.CreateAuthToken("reader", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	const endpoint = "/api/bot/settings_notifications"
	configEditTestRequest(t, app, fiber.MethodGet, endpoint, "acc", "", "", 401)
	configEditTestRequest(t, app, fiber.MethodGet, endpoint, "other", token, "", 403)
	configEditTestRequest(t, app, fiber.MethodPost, endpoint, "acc", token, `{"recipient":"external"}`, 405)
	raw := configEditTestRequest(t, app, fiber.MethodGet, endpoint, "acc", token, "", 200)
	if strings.Contains(string(raw), "secret") {
		t.Fatalf("notification configuration leaked: %s", raw)
	}
	var reply struct {
		Channels     []rpc.NotificationChannel `json:"channels"`
		TestDelivery string                    `json:"test_delivery"`
	}
	want := []rpc.NotificationChannel{
		{ID: 1, Type: "email", Scope: "bot"},
		{ID: 2, Type: "telegram", Scope: "bot", Enabled: true},
		{ID: 3, Type: "unknown", Scope: "bot", Enabled: true},
		{ID: 4, Type: "email", Scope: "account", Enabled: true},
	}
	if err := json.Unmarshal(raw, &reply); err != nil || !slices.Equal(reply.Channels, want) || reply.TestDelivery != "forbidden" {
		t.Fatalf("unexpected notification diagnostics: %s", raw)
	}
}

func TestSettingsNotificationTestDispatch(t *testing.T) {
	const secret = "test-notification-jwt"
	const endpoint = "/api/bot/settings_notifications_test"
	deps := testHandlerDeps(t)
	deps.NotificationTester = rpc.TestNotifications
	deps.DefaultAccount = "acc"
	deps.Accounts.Map()["other"] = &config.AccountConfig{}
	deps.Accounts.Map()["blocked"] = &config.AccountConfig{NoTrade: true}
	deps.Config = config.NewSpecWithDirs(&config.Config{
		Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{Users: []*config.UserConfig{
			{Username: "admin", AccRoles: map[string]string{"acc": "admin", "other": "admin", "blocked": "admin"}},
			{Username: "reader", AccRoles: map[string]string{"acc": "guest"}},
		}},
		RPCChannels: map[string]map[string]any{
			"disabled-private": {"type": "wework", "disable": true, "corp_secret": "private-secret"},
			"email-private":    {"type": "mail", "touser": "private-to"},
			"relay-private":    {"type": "telegram"},
			"other-private":    {"type": "wework", "accounts": []string{"other"}, "corp_secret": "never-send"},
		},
	}, t.TempDir(), "")
	h := newAPIHandlers(deps)
	app := fiber.New()
	h.RegAuthenticatedBotAPI(app, h.AuthMiddleware(secret))
	admin, err := access.CreateAuthToken("admin", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := access.CreateAuthToken("reader", secret, 1)
	if err != nil {
		t.Fatal(err)
	}
	const body = `{"idempotency_key":"test-key-one"}`
	configEditTestRequest(t, app, fiber.MethodPost, endpoint, "acc", "", body, 401)
	configEditTestRequest(t, app, fiber.MethodPost, endpoint, "acc", reader, body, 403)
	configEditTestRequest(t, app, fiber.MethodPost, endpoint, "other", admin, body, 403)
	configEditTestRequest(t, app, fiber.MethodGet, "/api/bot/settings_notifications", "other", admin, "", 403)
	deps.DefaultAccount = ""
	configEditTestRequest(t, app, fiber.MethodPost, endpoint, "blocked", admin, body, 403)
	deps.DefaultAccount = "acc"
	req := httptest.NewRequest(fiber.MethodPost, endpoint, strings.NewReader(body))
	req.Header.Set("X-Account", "acc")
	req.Header.Set("X-Authorization", "Bearer "+admin)
	req.Header.Set(fiber.HeaderContentType, "text/plain")
	response, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 415 {
		t.Fatalf("non-JSON test returned %d", response.StatusCode)
	}
	for _, invalid := range []string{
		`{}`, `{"idempotency_key":"../../etc/passwd"}`, `{"idempotency_key":"$(touch /tmp/notification)"}`,
		`{"idempotency_key":"test-key-one","recipient":"attacker@example.test"}`,
		`{"idempotency_key":"test-key-one","url":"http://127.0.0.1"}`,
		body + ` {"unexpected":true}`,
	} {
		configEditTestRequest(t, app, fiber.MethodPost, endpoint, "acc", admin, invalid, 400)
	}
	configEditTestRequest(t, app, fiber.MethodPost, endpoint+"?channel=../../config.yml", "acc", admin, body, 400)
	list := configEditTestRequest(t, app, fiber.MethodGet, "/api/bot/settings_notifications", "acc", admin, "", 200)
	if !strings.Contains(string(list), `"test_delivery":"available"`) {
		t.Fatalf("expected delivery capability: %s", list)
	}
	want := []rpc.NotificationTestResult{
		{ID: 1, Status: "skipped", Reason: "disabled"},
		{ID: 2, Status: "failed", Reason: "invalid_config"},
		{ID: 3, Status: "skipped", Reason: "unverified_relay"},
	}
	for _, replay := range []bool{false, true} {
		raw := configEditTestRequest(t, app, fiber.MethodPost, endpoint, "acc", admin, body, 200)
		var reply struct {
			Results    []rpc.NotificationTestResult `json:"results"`
			Idempotent bool                         `json:"idempotent"`
		}
		if strings.Contains(string(raw), "private") || json.Unmarshal(raw, &reply) != nil ||
			reply.Idempotent != replay || !slices.Equal(reply.Results, want) {
			t.Fatalf("unexpected dispatch response: %s", raw)
		}
	}
	configEditTestRequest(t, app, fiber.MethodPost, endpoint, "acc", admin, `{"idempotency_key":"another-key"}`, 429)
	records := configEditTestRequest(t, app, fiber.MethodGet, "/api/bot/remote_audit?action="+control.RemoteActionTestNotifications, "acc", admin, "", 200)
	var audit struct {
		Records []control.RemoteAuditRecord `json:"records"`
	}
	if strings.Contains(string(records), "private") || strings.Contains(string(records), "test-key-one") ||
		json.Unmarshal(records, &audit) != nil || len(audit.Records) != 3 {
		t.Fatalf("unexpected audit: %s", records)
	}
	for i, status := range []string{"rate_limited", "idempotent", "ok"} {
		record := audit.Records[i]
		if record.Status != status || record.Account != "acc" || record.Actor != "admin" ||
			record.Action != control.RemoteActionTestNotifications || record.Source != control.RemoteSourceWeb ||
			(i > 0 && (record.NotificationSkipped != 2 || record.NotificationFailed != 1)) {
			t.Fatalf("unexpected audit item: %+v", record)
		}
	}
}

func TestSettingsNotificationTestAbsentFromLiveMCP(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	session, ctx := liveMCPSession(t, app, "trading-admin", "acc")
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range list.Tools {
		// The read-only status tool is allowed; sending a test is dashboard-only.
		if strings.Contains(tool.Name, "notification") && strings.Contains(tool.Name, "test") {
			t.Fatalf("unexpected live MCP tool: %s", tool.Name)
		}
	}
}

func TestSettingsConfigOrigins(t *testing.T) {
	cfg := &config.Config{DisplayTimezone: "America/New_York"}
	running := map[string]string{"display_timezone": time.UTC.String(), "show_lang_code": "zh-CN"}
	saved := map[string]string{"display_timezone": "UTC", "show_lang_code": "en-US"}
	origins := safeguard.SettingsConfigOrigins(cfg, running, saved, true)
	if origins["display_timezone"] != (safeguard.SettingsConfigOrigin{RunningSource: "runtime_override", RestartState: "matches_running"}) ||
		origins["show_lang_code"] != (safeguard.SettingsConfigOrigin{RunningSource: "default", RestartState: "differs_from_running"}) {
		t.Fatalf("unexpected config provenance: %+v", origins)
	}
	if got := safeguard.SettingsConfigOrigins(cfg, running, saved, false)["show_lang_code"].RestartState; got != "unavailable" {
		t.Fatalf("read-only caller learned saved state: %q", got)
	}
	if got := safeguard.SettingsConfigOrigins(cfg, running, nil, true)["show_lang_code"].RestartState; got != "unsaved" {
		t.Fatalf("missing override should be unsaved, got %q", got)
	}
}
