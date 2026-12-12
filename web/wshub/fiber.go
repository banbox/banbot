package wshub

import (
	"time"

	"github.com/gofiber/contrib/websocket"
)

// FiberConn adapts a Fiber WebSocket connection to Conn. Control frames (WriteControl) may be sent
// concurrently with the writer, as the underlying connection allows.
type FiberConn struct{ *websocket.Conn }

// WriteText writes one text frame within timeout.
func (c FiberConn) WriteText(raw []byte, timeout time.Duration) error {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(timeout))
	return c.Conn.WriteMessage(websocket.TextMessage, raw)
}

// Close interrupts blocked reads and writes and closes the socket. fasthttp's hijack wrapper defers
// the real close until the handler returns, so the deadline makes the reader fail promptly.
func (c FiberConn) Close() {
	_ = c.Conn.NetConn().SetDeadline(time.Now())
	_ = c.Conn.Close()
}
