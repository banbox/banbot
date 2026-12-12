package live

import (
	"context"
	"regexp"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

var notificationTestKey = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type notificationTestIn struct {
	IdempotencyKey string `json:"idempotency_key" validate:"required,max=128"`
}

func (in *notificationTestIn) Validate() error {
	if !notificationTestKey.MatchString(in.IdempotencyKey) {
		return op.Invalid("idempotency_key", "a valid idempotency_key is required")
	}
	return nil
}

type notificationTestOut struct {
	Results    any  `json:"results"`
	Idempotent bool `json:"idempotent"`
}

// notificationTestOp sends a test message to the notification channels of the account. It needs an
// interactive administrator login and is not an MCP tool.
func (h *apiHandlers) notificationTestOp() op.Op {
	return accountOp(h, op.Meta{Name: "test_notifications", Path: "/settings_notifications_test", Method: "POST", Level: op.Trade, NoStore: true,
		Summary: "Send a test message to the notification channels of the account (administrator login, audited)"},
		func(ctx context.Context, account string, in notificationTestIn) (*notificationTestOut, error) {
			p, _ := op.PrincipalFrom(ctx)
			if !p.Verified || p.User == "" {
				return nil, fiber.NewError(fiber.StatusUnauthorized, "authentication required")
			}
			if !canTestSettingsNotifications(p, h.configView(), account) {
				return nil, fiber.NewError(fiber.StatusForbidden, "administrator role required on this robot")
			}
			result, err := h.remote.TestNotifications(ctx, strings.Clone(p.User), strings.Clone(account), in.IdempotencyKey)
			if err != nil {
				if err.Code == core.ErrOutOfResource {
					return nil, fiber.NewError(fiber.StatusTooManyRequests, err.Short())
				}
				return nil, fiber.NewError(fiber.StatusForbidden, "notification test unavailable for this account")
			}
			return &notificationTestOut{Results: result.Notifications, Idempotent: result.Idempotent}, nil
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

// canTestSettingsNotifications allows the audited test message to interactive administrators of a
// trading account.
func canTestSettingsNotifications(p op.Principal, cfg *config.Config, account string) bool {
	return p.Verified && strings.EqualFold(p.Roles[account], "admin") &&
		cfg != nil && cfg.Accounts[account] != nil && !cfg.Accounts[account].NoTrade
}
