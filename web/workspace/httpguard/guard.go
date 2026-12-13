// Package httpguard holds the request guards of the local diagnostic routes: the same-origin check, the body
// limit and the strict query check.
package httpguard

import (
	"net"
	"net/url"
	"slices"
	"strings"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// LimitBody rejects a request body above max bytes before the operation decodes it.
func LimitBody(max int) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if len(c.BodyRaw()) > max {
			return fiber.NewError(fiber.StatusRequestEntityTooLarge, "request body is too large")
		}
		return c.Next()
	}
}

// StrictOp is an operation whose query accepts exactly the listed parameters, each at most once.
type StrictOp struct {
	Allowed []string
	Op      op.Op
}

// strictQuery rejects a request whose query repeats a parameter or names one outside allowed.
func strictQuery(allowed []string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		c.Set(fiber.HeaderCacheControl, "no-store")
		if len(c.BodyRaw()) != 0 {
			return fiber.NewError(fiber.StatusBadRequest, "use query parameters")
		}
		values, err := url.ParseQuery(string(c.Context().URI().QueryString()))
		if err != nil {
			return fiber.NewError(fiber.StatusBadRequest, "invalid query")
		}
		for name, items := range values {
			if len(items) != 1 || items[0] == "" || !slices.Contains(allowed, name) {
				return fiber.NewError(fiber.StatusBadRequest, "invalid query")
			}
		}
		return c.Next()
	}
}

// MountStrict mounts ops on api with the given guards ahead of the query check.
func MountStrict(api fiber.Router, ops []StrictOp, guards ...fiber.Handler) {
	for _, item := range ops {
		before := append(append([]fiber.Handler(nil), guards...), strictQuery(item.Allowed))
		op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: before}, item.Op)
	}
}

// Ops lists the operations of ops for the OpenAPI document.
func Ops(ops []StrictOp) []op.Op {
	out := make([]op.Op, len(ops))
	for i, item := range ops {
		out[i] = item.Op
	}
	return out
}

// SameOriginLocal wraps next with the diagnostic guard. The production dev listener requires Basic Auth off
// loopback; the origin check keeps a different site from using the local browser's credentials or the
// password-free loopback listener.
func SameOriginLocal(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if c.Locals(base.AuthUserKey{}) != "banbot" && !localHost(string(c.Request().Header.Host())) {
			return fiber.ErrUnauthorized
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		if !base.SameOrigin(c) {
			return fiber.ErrForbidden
		}
		return next(c)
	}
}

// Guard is SameOriginLocal as route middleware.
func Guard() fiber.Handler {
	return SameOriginLocal(func(c *fiber.Ctx) error { return c.Next() })
}

func localHost(host string) bool {
	name, _, err := net.SplitHostPort(host)
	if err != nil {
		name = strings.Trim(host, "[]")
	}
	return strings.EqualFold(name, "localhost") || net.ParseIP(name).IsLoopback()
}
