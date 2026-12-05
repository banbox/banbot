package live

import (
	"context"
	"time"

	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/gofiber/fiber/v2"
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

func (h *apiHandlers) getLifecycle(c *fiber.Ctx) error {
	if _, ok := c.Locals("accounts").(map[string]string); !ok {
		return fiber.ErrUnauthorized
	}
	return h.withStatusAccount(c, func(account string) error {
		journal, readOwner := h.lifecycleSources(account)
		data := fiber.Map{"code": 200, "robot": journal.Snapshot()}
		if readOwner != nil {
			ctx, cancel := context.WithTimeout(c.UserContext(), time.Second)
			defer cancel()
			if owner := readOwner(ctx); owner != nil {
				data["owner"] = owner
			}
		}
		c.Set("Cache-Control", "no-store")
		return c.JSON(data)
	})
}
