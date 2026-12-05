package live

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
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
	deps.Config = config.NewSnapshotWithDirs(cfg, t.TempDir(), "")
	h := newAPIHandlers(deps)
	app := fiber.New()
	h.regApiBiz(app.Group("/api/bot", h.authMiddleware(secret)))
	token, err := CreateAuthToken("reader", secret, 1)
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
		Channels     []settingsNotificationChannel `json:"channels"`
		TestDelivery string                        `json:"test_delivery"`
	}
	want := []settingsNotificationChannel{
		{Type: "email", Scope: "bot"},
		{Type: "telegram", Scope: "bot", Enabled: true},
		{Type: "unknown", Scope: "bot", Enabled: true},
		{Type: "email", Scope: "account", Enabled: true},
	}
	if err := json.Unmarshal(raw, &reply); err != nil || !slices.Equal(reply.Channels, want) || reply.TestDelivery != "unavailable" {
		t.Fatalf("unexpected notification diagnostics: %s", raw)
	}
}

func TestSettingsConfigOrigins(t *testing.T) {
	cfg := &config.Config{DisplayTimezone: "America/New_York"}
	running := map[string]string{"display_timezone": time.UTC.String(), "show_lang_code": "zh-CN"}
	saved := map[string]string{"display_timezone": "UTC", "show_lang_code": "en-US"}
	origins := settingsConfigOrigins(cfg, running, saved, true)
	if origins["display_timezone"] != (settingsConfigOrigin{"runtime_override", "matches_running"}) ||
		origins["show_lang_code"] != (settingsConfigOrigin{"default", "differs_from_running"}) {
		t.Fatalf("unexpected config provenance: %+v", origins)
	}
	if got := settingsConfigOrigins(cfg, running, saved, false)["show_lang_code"].RestartState; got != "unavailable" {
		t.Fatalf("read-only caller learned saved state: %q", got)
	}
	if got := settingsConfigOrigins(cfg, running, nil, true)["show_lang_code"].RestartState; got != "unsaved" {
		t.Fatalf("missing override should be unsaved, got %q", got)
	}
}
