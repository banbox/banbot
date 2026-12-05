package base

import (
	"time"

	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

const ohlcvExpiryKey = "banbot.ohlcv.expiry"

func SetOHLCVExpiry(c *fiber.Ctx, expires time.Time) {
	c.Locals(ohlcvExpiryKey, expires)
}

func ohlcvSocket(handler func(*websocket.Conn)) fiber.Handler {
	return websocket.New(func(conn *websocket.Conn) {
		if expires, ok := conn.Locals(ohlcvExpiryKey).(time.Time); ok {
			// A read timeout returns control to the hub's connection cleanup.
			if conn.SetReadDeadline(expires) != nil {
				return
			}
		}
		handler(conn)
	}, websocket.Config{Subprotocols: []string{"banbot.ohlcv.v1"}})
}

func RegApiWebsocket(api fiber.Router) {
	api.Get("/ohlcv", ohlcvSocket(wsOHLCV))
}

func wsOHLCV(c *websocket.Conn) {
	legacyWsHub.serve(c)
}

func RegApiWebsocketWithHub(api fiber.Router, hub *WsHub) {
	api.Get("/ohlcv", ohlcvSocket(hub.serve))
}
