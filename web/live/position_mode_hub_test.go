package live

import (
	"net/http"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/gofiber/fiber/v2"
)

// A prod robot whose account is owned by a Hub (including the in-process one) holds no credentials, so the
// position mode is a typed hub_robot refusal rather than a failed exchange read on every page load.
func TestPositionModeHubRobotIsTyped(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{}
	app := fiber.New()
	RegisterBotAPI(app, deps)
	code, body := doReq(t, app, http.MethodGet, "/position_mode", "")
	if code != http.StatusConflict || !strings.Contains(body, `"reason":"hub_robot"`) {
		t.Fatalf("status %d, body %s", code, body)
	}
}
