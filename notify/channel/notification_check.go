package channel

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/notify"

	"github.com/banbox/banbot/config"
	"github.com/go-viper/mapstructure/v2"
)

const notificationTestTimeout = 8 * time.Second

// NotificationChannel contains only the settings page's public channel fields.
// IDs are positions in the account's list from the current config snapshot.
type NotificationChannel struct {
	ID      int    `json:"id"`
	Type    string `json:"type"`
	Scope   string `json:"scope"`
	Enabled bool   `json:"enabled"`
}

// NotificationTestResult and its statuses are shared with biz through package notify.
type NotificationTestResult = notify.NotificationTestResult

const (
	NotificationTestSent    = notify.NotificationTestSent
	NotificationTestFailed  = notify.NotificationTestFailed
	NotificationTestSkipped = notify.NotificationTestSkipped
)

type notificationTarget struct {
	NotificationChannel
	raw map[string]any
}

// NotificationChannels lists the bot channels and the selected account's overrides.
func NotificationChannels(cfg *config.Config, account string) []NotificationChannel {
	targets := notificationTargets(cfg, account)
	channels := make([]NotificationChannel, len(targets))
	for i, target := range targets {
		channels[i] = target.NotificationChannel
	}
	return channels
}

func notificationTargets(cfg *config.Config, account string) []notificationTarget {
	if cfg == nil || account == "" || cfg.Accounts[account] == nil {
		return nil
	}
	overrides := make(map[string]map[string]any)
	if acct := cfg.Accounts[account]; !acct.NoTrade {
		for _, raw := range acct.RPCChannels {
			name, _ := raw["name"].(string)
			if base := cfg.RPCChannels[name]; name != "" && base != nil {
				effective := maps.Clone(base)
				maps.Copy(effective, raw)
				if _, explicit := raw["accounts"]; !explicit {
					effective["accounts"] = []string{account}
				}
				overrides[name] = effective
			}
		}
	}

	var targets []notificationTarget
	for _, name := range slices.Sorted(maps.Keys(cfg.RPCChannels)) {
		if target, ok := newNotificationTarget(cfg.RPCChannels[name], "bot", account); ok {
			targets = append(targets, target)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(overrides)) {
		if target, ok := newNotificationTarget(overrides[name], "account", account); ok {
			targets = append(targets, target)
		}
	}
	for i := range targets {
		targets[i].ID = i + 1
	}
	return targets
}

func newNotificationTarget(raw map[string]any, scope, account string) (notificationTarget, bool) {
	var fields struct {
		Accounts []string `mapstructure:"accounts"`
		Disable  bool     `mapstructure:"disable"`
	}
	if err := mapstructure.Decode(raw, &fields); err != nil ||
		len(fields.Accounts) > 0 && !slices.Contains(fields.Accounts, account) {
		return notificationTarget{}, false
	}
	channelType, _ := raw["type"].(string)
	switch channelType {
	case "mail", "email":
		channelType = "email"
	case "wework", "telegram":
	default:
		channelType = "unknown"
	}
	return notificationTarget{
		NotificationChannel: NotificationChannel{Type: channelType, Scope: scope, Enabled: !fields.Disable},
		raw:                 raw,
	}, true
}

// TestNotifications waits for a provider response per eligible channel, using
// a shared deadline. A test does not start or enqueue work into an RPC session.
func TestNotifications(ctx context.Context, cfg *config.Config, account string) []NotificationTestResult {
	targets := notificationTargets(cfg, account)
	results := make([]NotificationTestResult, len(targets))
	if len(targets) == 0 {
		return results
	}
	ctx, cancel := context.WithTimeout(ctx, notificationTestTimeout)
	defer cancel()

	workers := min(4, len(targets))
	var wg sync.WaitGroup
	sender := notificationTestSender{}
	for i := range workers {
		wg.Go(func() {
			for index := i; index < len(targets); index += workers {
				results[index] = testNotificationTarget(ctx, sender, targets[index], cfg.Mail)
			}
		})
	}
	wg.Wait()
	return results
}

func testNotificationTarget(ctx context.Context, sender notificationTestSender, target notificationTarget, mail *config.MailConfig) NotificationTestResult {
	result := NotificationTestResult{ID: target.ID, Status: NotificationTestSkipped}
	switch {
	case !target.Enabled:
		result.Reason = "disabled"
	case target.Type == "unknown":
		result.Reason = "unsupported"
	default:
		token, hasToken := target.raw["token"]
		_, hasChatID := target.raw["chat_id"]
		if target.Type == "telegram" && (!hasToken || token == "" || !hasChatID) {
			result.Reason = "unverified_relay"
			return result
		}
		result.Status = NotificationTestSent
		result.Reason = sender.send(ctx, target.Type, target.raw, mail)
		if result.Reason != "" {
			result.Status = NotificationTestFailed
		}
	}
	return result
}
