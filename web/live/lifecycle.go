package live

import (
	"context"

	"github.com/banbox/banbot/internal/lifecycle"
)

type dashboardLifecycle interface {
	DashboardLifecycle(account string) (*lifecycle.Journal, func(context.Context) *lifecycle.Snapshot)
}

func (h *apiHandlers) lifecycleSources(account string) (*lifecycle.Journal, func(context.Context) *lifecycle.Snapshot) {
	if h.lifecycle != nil {
		return h.lifecycle.DashboardLifecycle(account)
	}
	return nil, nil
}
