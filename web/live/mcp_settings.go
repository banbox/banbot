package live

import (
	"context"
	"slices"

	"github.com/banbox/banbot/rpc"
	"github.com/banbox/banbot/web/mcp"
)

func (h *apiHandlers) registerMCPSettings(r *mcp.Registry) {
	registerLiveRead(r, "get_notification_status", "Read which notification channels are configured and enabled for the account (credentials are never returned). Use it to check where alerts go. Sending a test message is dashboard-only (administrator, audited) and is not available here",
		func(_ context.Context, account string, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
			cfg := h.configView()
			if cfg == nil {
				return nil, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "runtime configuration is unavailable"}
			}
			channels := rpc.NotificationChannels(cfg, account)
			delivery := "unavailable"
			if cfg.Accounts[account] != nil && !cfg.Accounts[account].NoTrade &&
				slices.ContainsFunc(channels, func(channel rpc.NotificationChannel) bool { return channel.Enabled }) {
				delivery = "available"
			}
			return map[string]any{"channels": channels, "test_delivery": delivery}, nil
		})
}
