package common

import (
	"context"

	"github.com/banbox/banbot/internal/lifecycle"
)

type DashboardLifecycle interface {
	DashboardLifecycle(account string) (*lifecycle.Journal, func(context.Context) *lifecycle.Snapshot)
}

func (h *Core) LifecycleSources(account string) (*lifecycle.Journal, func(context.Context) *lifecycle.Snapshot) {
	if h.Lifecycle != nil {
		return h.Lifecycle.DashboardLifecycle(account)
	}
	return nil, nil
}
