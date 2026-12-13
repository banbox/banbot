package dev

import (
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

func newWebApp() *fiber.App                { return base.NewApp() }
func newDevHTTPApp(pw string) *fiber.App   { return base.NewGuardedApp(pw) }
func webBasicAuth(pw string) fiber.Handler { return base.BasicAuth(pw) }
