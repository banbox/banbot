package deploy

import (
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

func webBasicAuth(pw string) fiber.Handler { return base.BasicAuth(pw) }
