package safeguard

import (
	"strings"

	"github.com/banbox/banbot/config"
)

type SettingsConfigOrigin struct {
	RunningSource string `json:"running_source"`
	RestartState  string `json:"restart_state"`
}

func SettingsConfigOrigins(cfg *config.Config, running, saved map[string]string, canReadSaved bool) map[string]SettingsConfigOrigin {
	timezoneSource := "runtime"
	if configured, err := cfg.ResolveDisplayLocation(""); err == nil && configured.String() != running["display_timezone"] {
		timezoneSource = "runtime_override"
	}
	languageSource := "runtime"
	if strings.TrimSpace(cfg.ShowLangCode) == "" {
		languageSource = "default"
	}
	origins := map[string]SettingsConfigOrigin{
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
