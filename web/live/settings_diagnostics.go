package live

import (
	"maps"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/utils"
	"github.com/go-viper/mapstructure/v2"
	"github.com/gofiber/fiber/v2"
)

type settingsNotificationChannel struct {
	Type    string `json:"type"`
	Scope   string `json:"scope"`
	Enabled bool   `json:"enabled"`
}

func (h *apiHandlers) regSettingsDiagnosticsAPI(api fiber.Router) {
	api.Get("/settings_notifications", h.getSettingsNotifications)
}

func (h *apiHandlers) getSettingsNotifications(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	actor, _ := c.Locals("user").(string)
	if actor == "" {
		return fiber.NewError(fiber.StatusUnauthorized, "authentication required")
	}
	if _, ok := c.Locals("accounts").(map[string]string); !ok {
		return fiber.NewError(fiber.StatusForbidden, "account unauthorized")
	}
	return wrapAccount(c, func(account string) error {
		cfg := h.configView()
		if cfg == nil {
			return fiber.NewError(fiber.StatusServiceUnavailable, "runtime configuration is unavailable")
		}
		return c.JSON(fiber.Map{
			"channels":      settingsNotificationChannels(cfg, account),
			"test_delivery": "unavailable",
		})
	})
}

func settingsNotificationChannels(cfg *config.Config, account string) []settingsNotificationChannel {
	channels := make([]settingsNotificationChannel, 0)
	for _, name := range slices.Sorted(maps.Keys(cfg.RPCChannels)) {
		if row, ok := settingsNotificationRow(cfg.RPCChannels[name], "bot", account); ok {
			channels = append(channels, row)
		}
	}
	if acct := cfg.Accounts[account]; acct != nil && !acct.NoTrade {
		overrides := make(map[string]map[string]any)
		for _, raw := range acct.RPCChannels {
			name := utils.GetMapVal(raw, "name", "")
			if base := cfg.RPCChannels[name]; name != "" && base != nil {
				effective := maps.Clone(base)
				maps.Copy(effective, raw)
				// The RPC builder supplies the owning account when the
				// override does not declare an explicit account filter.
				if _, explicit := raw["accounts"]; !explicit {
					effective["accounts"] = []string{account}
				}
				overrides[name] = effective
			}
		}
		for _, name := range slices.Sorted(maps.Keys(overrides)) {
			if row, ok := settingsNotificationRow(overrides[name], "account", account); ok {
				channels = append(channels, row)
			}
		}
	}
	return channels
}

func settingsNotificationRow(raw map[string]any, scope, account string) (settingsNotificationChannel, bool) {
	var fields struct {
		Accounts []string `mapstructure:"accounts"`
		Disable  bool     `mapstructure:"disable"`
	}
	if err := mapstructure.Decode(raw, &fields); err != nil {
		return settingsNotificationChannel{}, false
	}
	if len(fields.Accounts) > 0 && !slices.Contains(fields.Accounts, account) {
		return settingsNotificationChannel{}, false
	}
	channelType := utils.GetMapVal(raw, "type", "")
	switch channelType {
	case "mail", "email":
		channelType = "email"
	case "wework", "telegram":
	default:
		channelType = "unknown"
	}
	return settingsNotificationChannel{Type: channelType, Scope: scope, Enabled: !fields.Disable}, true
}

type settingsConfigOrigin struct {
	RunningSource string `json:"running_source"`
	RestartState  string `json:"restart_state"`
}

func settingsConfigOrigins(cfg *config.Config, running, saved map[string]string, canReadSaved bool) map[string]settingsConfigOrigin {
	timezoneSource := "runtime"
	if configured, err := cfg.ResolveDisplayLocation(""); err == nil && configured.String() != running["display_timezone"] {
		timezoneSource = "runtime_override"
	}
	languageSource := "runtime"
	if strings.TrimSpace(cfg.ShowLangCode) == "" {
		languageSource = "default"
	}
	origins := map[string]settingsConfigOrigin{
		"display_timezone": {RunningSource: timezoneSource},
		"show_lang_code":   {RunningSource: languageSource},
	}
	for field, origin := range origins {
		value, hasSaved := saved[field]
		switch {
		case !canReadSaved:
			origin.RestartState = "unavailable"
		case !hasSaved:
			origin.RestartState = "unsaved"
		case value == running[field]:
			origin.RestartState = "matches_running"
		default:
			origin.RestartState = "differs_from_running"
		}
		origins[field] = origin
	}
	return origins
}
