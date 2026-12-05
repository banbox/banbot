package live

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"regexp"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rpc"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) regSettingsDiagnosticsAPI(api fiber.Router) {
	api.Get("/settings_notifications", h.getSettingsNotifications)
	api.Post("/settings_notifications_test", h.postSettingsNotificationsTest)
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
	return h.withStatusAccount(c, func(account string) error {
		cfg := h.configView()
		if cfg == nil {
			return fiber.NewError(fiber.StatusServiceUnavailable, "runtime configuration is unavailable")
		}
		channels := rpc.NotificationChannels(cfg, account)
		delivery := "unavailable"
		if !canTestSettingsNotifications(c, cfg, account) {
			delivery = "forbidden"
		} else if slices.ContainsFunc(channels, func(channel rpc.NotificationChannel) bool { return channel.Enabled }) {
			delivery = "available"
		}
		return c.JSON(fiber.Map{"channels": channels, "test_delivery": delivery})
	})
}

func canTestSettingsNotifications(c *fiber.Ctx, cfg *config.Config, account string) bool {
	verified, _ := c.Locals(jwtVerifiedKey{}).(bool)
	roles, _ := c.Locals("accounts").(map[string]string)
	return verified && strings.EqualFold(roles[account], "admin") &&
		cfg != nil && cfg.Accounts[account] != nil && !cfg.Accounts[account].NoTrade
}

var notificationTestKey = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func (h *apiHandlers) postSettingsNotificationsTest(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	actor, _ := c.Locals("user").(string)
	if verified, _ := c.Locals(jwtVerifiedKey{}).(bool); !verified || actor == "" {
		return fiber.NewError(fiber.StatusUnauthorized, "authentication required")
	}
	return h.withStatusAccount(c, func(account string) error {
		if !canTestSettingsNotifications(c, h.configView(), account) {
			return fiber.NewError(fiber.StatusForbidden, "administrator role required on this robot")
		}
		mediaType, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
		if mediaType != fiber.MIMEApplicationJSON {
			return fiber.NewError(fiber.StatusUnsupportedMediaType, "application/json required")
		}
		body := c.Body()
		if len(body) > 512 || len(c.Request().URI().QueryString()) > 0 {
			return fiber.NewError(fiber.StatusBadRequest, "invalid notification test request")
		}
		var request struct {
			Key string `json:"idempotency_key"`
		}
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil || decoder.Decode(new(any)) != io.EOF ||
			!notificationTestKey.MatchString(request.Key) {
			return fiber.NewError(fiber.StatusBadRequest, "a valid idempotency_key is required")
		}

		result, err := h.remote.TestNotifications(c.UserContext(), strings.Clone(actor), strings.Clone(account), request.Key)
		if err != nil {
			if err.Code == core.ErrOutOfResource {
				return fiber.NewError(fiber.StatusTooManyRequests, err.Short())
			}
			return fiber.NewError(fiber.StatusForbidden, "notification test unavailable for this account")
		}
		return c.JSON(fiber.Map{"results": result.Notifications, "idempotent": result.Idempotent})
	})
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
