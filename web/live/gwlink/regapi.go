package gwlink

import (
	"github.com/gofiber/fiber/v2"
)

func (h *Link) RegApiBiz(api fiber.Router) {
	h.MountBotOps(api)
	h.RegStatusAPI(api)
	h.RegFactorAPI(api)
	h.regAgentAPI(api)
	h.RegScriptAPI(api)
}
