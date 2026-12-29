package dev

import (
	"context"
	"strings"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/gofiber/fiber/v2"
)

type confirmListOut struct {
	Items []confirm.Item `json:"items"`
}

type confirmDecideIn struct {
	ID      string `json:"id" validate:"required,max=64"`
	Approve bool   `json:"approve"`
}

// confirmOps are the approvals of destructive tool calls. They are REST only, so no tool can reach them.
func (s *DevServer) confirmOps() []op.Op {
	store := &s.McpWrites.Confirms
	return []op.Op{
		devapi.Pure(devapi.ReadMeta("list_confirms", "/confirms", "List the destructive tool calls waiting for approval"),
			func(context.Context, struct{}) (confirmListOut, error) {
				return confirmListOut{Items: store.List()}, nil
			}),
		devapi.Pure(devapi.WriteMeta("decide_confirm", "/confirms/decide", "Approve or reject one waiting tool call", op.Edit),
			func(_ context.Context, in confirmDecideIn) (op.Ack, error) {
				return op.Ack{OK: true}, store.Decide(in.ID, in.Approve)
			}),
	}
}

// regConfirmAPI serves the approvals and enables them: from here on the MCP clients of this process can ask
// a person.
func (s *DevServer) regConfirmAPI(api fiber.Router) {
	s.McpWrites.Confirms.Enable()
	ops := s.confirmOps()
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal}, ops[0])
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{browserWrite}}, ops[1])
}

// browserWrite admits only a write a browser sent from this server's own pages: it names a matching Origin,
// carries no token credential and posts JSON. The app's authentication runs before it.
func browserWrite(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	auth := c.Get(fiber.HeaderAuthorization)
	if c.Get(fiber.HeaderOrigin) == "" || !base.SameOrigin(c) ||
		auth != "" && !strings.HasPrefix(strings.ToLower(auth), "basic ") {
		return fiber.ErrForbidden
	}
	return base.JSONOnly(c)
}
