package wshub

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/gofiber/contrib/websocket"
)

var errConnClosed = errors.New("wshub: connection closed")

// FiberConn adapts a Fiber WebSocket connection to Conn. Control frames (WriteControl) may be sent
// concurrently with the writer, as the underlying connection allows. Fiber recycles the connection
// once its handler returns, so Hub.Serve waits for the writer before the handler may return.
type FiberConn struct {
	*websocket.Conn
	closed atomic.Bool
}

// NewFiberConn wraps conn.
func NewFiberConn(conn *websocket.Conn) *FiberConn { return &FiberConn{Conn: conn} }

// WriteText writes one text frame within timeout; it fails once the connection is closed, so a
// write racing Close cannot re-arm the write deadline that Close set.
func (c *FiberConn) WriteText(raw []byte, timeout time.Duration) error {
	if c.closed.Load() {
		return errConnClosed
	}
	_ = c.Conn.SetWriteDeadline(time.Now().Add(timeout))
	if c.closed.Load() {
		return errConnClosed
	}
	return c.Conn.WriteMessage(websocket.TextMessage, raw)
}

// Close interrupts blocked reads and writes and closes the socket. fasthttp's hijack wrapper defers
// the real close until the handler returns, so the deadline makes the reader fail promptly.
func (c *FiberConn) Close() {
	c.closed.Store(true)
	_ = c.Conn.NetConn().SetDeadline(time.Now())
	_ = c.Conn.Close()
}
